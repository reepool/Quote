"""Effective annual report projections, decision history, and content invalidation."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any

from .models import (
    AssetAvailability,
    EFFECTIVE_ANNUAL_REPORT_SCHEMA_VERSION,
    EFFECTIVE_DECISION_SCHEMA_VERSION,
    EffectiveAnnualReport,
    EffectiveAnnualReportDecision,
    EffectiveDecisionKind,
    EffectiveDecisionState,
    IntegrityStatus,
    canonical_json,
    normalize_instrument_id,
    normalize_source,
    stable_id,
    utc_now_iso,
)
from .schema_store import (
    AnnouncementAssetSchemaStore,
    CHANGE_EVENT_POLICY_VERSION,
    _UNSET,
    _json_load,
    _require_effective,
    _require_row,
)


_UPSERT_EFFECTIVE_SQL = """
INSERT INTO effective_annual_reports(
    asset_id, schema_version, instrument_id, fiscal_year,
    report_period, announcement_id, attachment_id, version_id,
    content_hash, source, source_announcement_id, published_at,
    document_family, variant, is_full_report, classifier_version,
    decision_state, availability,
    predecessor_asset_id, pending_candidate_id, activated_at,
    last_checked_at, decision_reasons_json, decision_evidence_json,
    equivalent_source_filings_json, canonical_projection_policy_version,
    evidence_set_hash, visibility_state, created_at, updated_at
) VALUES(
    ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?,
    ?, ?, ?, ?, ?, ?
)
ON CONFLICT(instrument_id, fiscal_year) DO UPDATE SET
    asset_id=excluded.asset_id,
    report_period=excluded.report_period,
    announcement_id=excluded.announcement_id,
    attachment_id=excluded.attachment_id,
    version_id=excluded.version_id,
    content_hash=excluded.content_hash,
    source=excluded.source,
    source_announcement_id=excluded.source_announcement_id,
    published_at=excluded.published_at,
    document_family=excluded.document_family,
    variant=excluded.variant,
    is_full_report=excluded.is_full_report,
    classifier_version=excluded.classifier_version,
    decision_state=excluded.decision_state,
    availability=excluded.availability,
    predecessor_asset_id=excluded.predecessor_asset_id,
    pending_candidate_id=excluded.pending_candidate_id,
    activated_at=excluded.activated_at,
    last_checked_at=excluded.last_checked_at,
    decision_reasons_json=excluded.decision_reasons_json,
    decision_evidence_json=excluded.decision_evidence_json,
    equivalent_source_filings_json=excluded.equivalent_source_filings_json,
    canonical_projection_policy_version=excluded.canonical_projection_policy_version,
    evidence_set_hash=excluded.evidence_set_hash,
    visibility_state=excluded.visibility_state,
    updated_at=excluded.updated_at
"""


class EffectiveReportStore:
    """Effective annual report projections, decision history, and content invalidation."""

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    def upsert_effective_report(
        self, report: EffectiveAnnualReport
    ) -> EffectiveAnnualReport:
        committed, _, activated = self.activate_effective_report(report)
        if not activated or committed is None:
            raise RuntimeError("effective annual-report upsert did not commit")
        return committed

    def activate_effective_report(
        self,
        report: EffectiveAnnualReport,
        *,
        expected_current_asset_id: str | None | object = _UNSET,
    ) -> tuple[EffectiveAnnualReport | None, str | None, bool]:
        """Atomically project the selected report and append its decision event."""
        now = utc_now_iso()
        instrument_id = normalize_instrument_id(report.instrument_id)
        fiscal_year = int(report.fiscal_year)
        with self._repo.transaction() as conn:
            prior_row = conn.execute(
                """SELECT e.*, b.canonical_path AS prior_canonical_path
                   FROM effective_annual_reports e
                   LEFT JOIN official_document_blobs b ON b.content_hash=e.content_hash
                   WHERE e.instrument_id=? AND e.fiscal_year=?""",
                (instrument_id, fiscal_year),
            ).fetchone()
            prior = None if prior_row is None else AnnouncementAssetSchemaStore._effective_from_row(prior_row)
            if expected_current_asset_id is not _UNSET:
                actual_current_asset_id = None if prior is None else prior.asset_id
                if actual_current_asset_id != expected_current_asset_id:
                    return prior, None, False
            if prior is not None and prior.asset_id != report.asset_id:
                # The replacement edge is repository-owned evidence.  Do not
                # trust a stale caller to name a different predecessor.
                report = replace(report, predecessor_asset_id=prior.asset_id)
            if report.content_hash is None:
                raise ValueError(
                    "an effective annual-report decision requires a replacement blob"
                )
            decision_kind = (
                EffectiveDecisionKind.INITIAL_ACTIVATION
                if prior is None
                else (
                    EffectiveDecisionKind.PROJECTION_UPDATE
                    if prior.asset_id == report.asset_id
                    else EffectiveDecisionKind.REPLACEMENT
                )
            )
            event_type = (
                "added"
                if decision_kind is EffectiveDecisionKind.INITIAL_ACTIVATION
                else (
                    "repaired"
                    if decision_kind is EffectiveDecisionKind.PROJECTION_UPDATE
                    else "replaced"
                )
            )
            event_key = stable_id(
                "event",
                event_type,
                instrument_id,
                fiscal_year,
                None if prior is None else prior.asset_id,
                report.asset_id,
                report.last_checked_at,
                now,
            )
            decision_id = stable_id("decision", event_key)
            self._upsert_effective_conn(conn, report, now=now)
            if report.content_hash:
                pin_id = stable_id(
                    "pin", report.content_hash, "effective_asset", report.asset_id
                )
                conn.execute(
                    """INSERT INTO official_asset_retention_pins(
                           pin_id, blob_hash, pin_type, pin_key, created_at,
                           metadata_json
                       ) VALUES(?, ?, 'effective_asset', ?, ?, '{}')
                       ON CONFLICT(pin_id) DO UPDATE SET
                           released_at=NULL,
                           metadata_json=excluded.metadata_json""",
                    (pin_id, report.content_hash, report.asset_id, now),
                )
            if (
                prior is not None
                and prior.asset_id != report.asset_id
                and prior.content_hash
            ):
                conn.execute(
                    """UPDATE official_asset_retention_pins SET released_at=?
                       WHERE blob_hash=? AND pin_type='effective_asset'
                         AND pin_key=? AND released_at IS NULL""",
                    (now, prior.content_hash, prior.asset_id),
                )
            decision_policy_version = str(
                report.decision_evidence.get("decision_policy_version")
                or report.canonical_projection_policy_version
            )
            conn.execute(
                """INSERT INTO official_asset_change_events(
                       event_key, event_type, instrument_id, fiscal_year,
                       asset_id, predecessor_asset_id, content_hash,
                       trigger_origin, dispatch_policy_version,
                       payload_json, created_at
                   ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    event_key,
                    event_type,
                    instrument_id,
                    fiscal_year,
                    report.asset_id,
                    None if prior is None else prior.asset_id,
                    report.content_hash,
                    "effective_decision",
                    CHANGE_EVENT_POLICY_VERSION,
                    canonical_json(
                        {
                            "schema_version": "official_asset_change_event.v1",
                            "decision_id": decision_id,
                            "decision_kind": decision_kind.value,
                            "report_period": report.report_period,
                            "source": report.source,
                            "source_announcement_id": report.source_announcement_id,
                            "decision_state": report.decision_state.value,
                            "availability": report.availability.value,
                            "visibility_state": report.visibility_state,
                            "pending_candidate_id": report.pending_candidate_id,
                            "decision_policy_version": decision_policy_version,
                        }
                    ),
                    now,
                ),
            )
            self._append_effective_decision_conn(
                conn,
                decision_id=decision_id,
                decision_kind=decision_kind,
                prior=prior,
                replacement=report,
                decision_state=report.decision_state,
                classifier_version=report.classifier_version,
                decision_policy_version=decision_policy_version,
                decision_reasons=report.decision_reasons,
                decision_evidence={
                    **dict(report.decision_evidence),
                    "equivalent_source_filings": [
                        item.as_dict() for item in report.equivalent_source_filings
                    ],
                    "evidence_set_hash": report.evidence_set_hash,
                    "variant": report.variant.value,
                    "availability": report.availability.value,
                },
                activated_at=report.activated_at or now,
                outbox_event_key=event_key,
                created_at=now,
            )
            row = conn.execute(
                """SELECT * FROM effective_annual_reports
                   WHERE instrument_id=? AND fiscal_year=?""",
                (instrument_id, fiscal_year),
            ).fetchone()
        return AnnouncementAssetSchemaStore._effective_from_row(_require_row(row)), None, True

    def withdraw_effective_report_without_replacement(
        self,
        instrument_id: str,
        fiscal_year: int,
        *,
        expected_current_asset_id: str,
        classifier_version: str,
        decision_policy_version: str,
        decision_reasons: Sequence[str],
        decision_evidence: Mapping[str, Any],
        activated_at: str | None = None,
    ) -> tuple[str | None, bool]:
        """Atomically clear a legally withdrawn winner and append a tombstone."""

        instrument_id = normalize_instrument_id(instrument_id)
        fiscal_year = int(fiscal_year)
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            prior_row = conn.execute(
                """SELECT e.*, b.canonical_path AS prior_canonical_path
                   FROM effective_annual_reports e
                   LEFT JOIN official_document_blobs b ON b.content_hash=e.content_hash
                   WHERE e.instrument_id=? AND e.fiscal_year=?""",
                (instrument_id, fiscal_year),
            ).fetchone()
            if prior_row is None:
                return None, False
            prior = AnnouncementAssetSchemaStore._effective_from_row(prior_row)
            if prior.asset_id != expected_current_asset_id:
                return None, False
            if not prior.content_hash or not prior_row["prior_canonical_path"]:
                raise ValueError(
                    "withdrawal tombstone requires a retained predecessor blob"
                )
            event_key = stable_id(
                "event",
                "withdrawn_without_replacement",
                instrument_id,
                fiscal_year,
                prior.asset_id,
                now,
            )
            decision_id = stable_id("decision", event_key)
            conn.execute(
                """INSERT INTO official_asset_change_events(
                       event_key, event_type, instrument_id, fiscal_year,
                       asset_id, predecessor_asset_id, content_hash,
                       trigger_origin, dispatch_policy_version,
                       payload_json, created_at
                   ) VALUES(?, 'withdrawn', ?, ?, NULL, ?, NULL,
                            'effective_decision', ?, ?, ?)""",
                (
                    event_key,
                    instrument_id,
                    fiscal_year,
                    prior.asset_id,
                    CHANGE_EVENT_POLICY_VERSION,
                    canonical_json(
                        {
                            "schema_version": "official_asset_change_event.v1",
                            "decision_id": decision_id,
                            "decision_kind": "withdrawn_without_replacement",
                            "decision_state": "withdrawn",
                            "availability": "blocked",
                        }
                    ),
                    now,
                ),
            )
            self._append_effective_decision_conn(
                conn,
                decision_id=decision_id,
                decision_kind=(EffectiveDecisionKind.WITHDRAWN_WITHOUT_REPLACEMENT),
                prior=prior,
                replacement=None,
                decision_state=EffectiveDecisionState.WITHDRAWN,
                classifier_version=classifier_version,
                decision_policy_version=decision_policy_version,
                decision_reasons=decision_reasons,
                decision_evidence=decision_evidence,
                activated_at=activated_at or now,
                outbox_event_key=event_key,
                created_at=now,
            )
            conn.execute(
                """UPDATE official_asset_retention_pins SET released_at=?
                   WHERE blob_hash=? AND pin_type='effective_asset'
                     AND pin_key=? AND released_at IS NULL""",
                (now, prior.content_hash, prior.asset_id),
            )
            conn.execute(
                """DELETE FROM effective_annual_reports
                   WHERE instrument_id=? AND fiscal_year=? AND asset_id=?""",
                (instrument_id, fiscal_year, prior.asset_id),
            )
        return None, True

    def list_effective_decisions(
        self,
        *,
        instrument_id: str | None = None,
        fiscal_year: int | None = None,
    ) -> list[EffectiveAnnualReportDecision]:
        clauses: list[str] = []
        params: list[Any] = []
        if instrument_id is not None:
            clauses.append("instrument_id=?")
            params.append(normalize_instrument_id(instrument_id))
        if fiscal_year is not None:
            clauses.append("fiscal_year=?")
            params.append(int(fiscal_year))
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self._repo.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM official_annual_report_decisions"
                + where
                + " ORDER BY decision_sequence",
                tuple(params),
            ).fetchall()
        return [AnnouncementAssetSchemaStore._effective_decision_from_row(row) for row in rows]

    def get_effective_decision(
        self, decision_id: str
    ) -> EffectiveAnnualReportDecision | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_annual_report_decisions WHERE decision_id=?",
                (decision_id,),
            ).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._effective_decision_from_row(row)

    def get_effective_report(
        self,
        instrument_id: str,
        fiscal_year: int | None = None,
        *,
        document_family: str = "annual_report",
        knowledge_cutoff: str | None = None,
        include_shadow: bool = False,
    ) -> EffectiveAnnualReport | None:
        clauses = ["e.instrument_id=?", "e.document_family=?"]
        params: list[Any] = [
            normalize_instrument_id(instrument_id),
            str(document_family).strip().lower(),
        ]
        if not include_shadow:
            clauses.append("e.visibility_state='production'")
        if fiscal_year is not None:
            clauses.append("e.fiscal_year=?")
            params.append(int(fiscal_year))
        if knowledge_cutoff is not None:
            clauses.append(
                "(e.published_at IS NULL OR julianday(e.published_at)<=julianday(?))"
            )
            params.append(knowledge_cutoff)
            clauses.append(
                "(v.version_available_at IS NULL OR v.version_available_at='' "
                "OR julianday(v.version_available_at)<=julianday(?))"
            )
            params.append(knowledge_cutoff)
        sql = (
            "SELECT e.* FROM effective_annual_reports e "
            "LEFT JOIN official_attachment_versions v ON v.version_id=e.version_id "
            "WHERE "
            + " AND ".join(clauses)
            + " ORDER BY e.fiscal_year DESC, e.published_at DESC LIMIT 1"
        )
        with self._repo.connection() as conn:
            row = conn.execute(sql, tuple(params)).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._effective_from_row(row)

    def get_effective_report_by_asset_id(
        self, asset_id: str, *, include_shadow: bool = False
    ) -> EffectiveAnnualReport | None:
        visibility = "" if include_shadow else " AND visibility_state='production'"
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM effective_annual_reports WHERE asset_id=?" + visibility,
                (asset_id,),
            ).fetchone()
        return None if row is None else AnnouncementAssetSchemaStore._effective_from_row(row)

    def list_effective_reports(
        self,
        *,
        instrument_id: str | None = None,
        document_family: str = "annual_report",
        source: str | None = None,
        availability: AssetAvailability | None = None,
        include_shadow: bool = False,
        limit: int = 100,
        offset: int = 0,
    ) -> list[EffectiveAnnualReport]:
        clauses: list[str] = ["document_family=?"]
        params: list[Any] = [str(document_family).strip().lower()]
        if not include_shadow:
            clauses.append("visibility_state='production'")
        if instrument_id:
            clauses.append("instrument_id=?")
            params.append(normalize_instrument_id(instrument_id))
        if source:
            clauses.append("source=?")
            params.append(normalize_source(source))
        if availability:
            clauses.append("availability=?")
            params.append(availability.value)
            if availability is AssetAvailability.LOCAL_VALID:
                clauses.append(
                    "EXISTS (SELECT 1 FROM official_document_blobs b "
                    "WHERE b.content_hash=effective_annual_reports.content_hash "
                    "AND b.integrity_status='valid' "
                    "AND NULLIF(TRIM(b.canonical_path), '') IS NOT NULL)"
                )
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        params.extend((max(1, min(int(limit), 1000)), max(0, int(offset))))
        with self._repo.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM effective_annual_reports"
                + where
                + " ORDER BY fiscal_year DESC, published_at DESC LIMIT ? OFFSET ?",
                tuple(params),
            ).fetchall()
        return [AnnouncementAssetSchemaStore._effective_from_row(row) for row in rows]

    def mark_effective_content_invalid(
        self,
        asset_id: str,
        *,
        integrity_status: IntegrityStatus,
        reason: str,
    ) -> EffectiveAnnualReport:
        """Persist a fail-closed projection after an external file mutation."""

        if integrity_status in {IntegrityStatus.VALID, IntegrityStatus.UNCHECKED}:
            raise ValueError(
                "invalid content projection requires a failing integrity status"
            )
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM effective_annual_reports WHERE asset_id=?",
                (str(asset_id),),
            ).fetchone()
            current = AnnouncementAssetSchemaStore._effective_from_row(_require_row(row))
            reasons = list(current.decision_reasons)
            if reason not in reasons:
                reasons.append(str(reason))
            evidence = dict(current.decision_evidence)
            evidence["content_integrity_failure"] = {
                "status": integrity_status.value,
                "reason": str(reason),
                "observed_at": now,
            }
            if current.content_hash:
                self._mark_content_hash_invalid_conn(
                    conn,
                    content_hash=current.content_hash,
                    integrity_status=integrity_status,
                    reason=str(reason),
                    now=now,
                )
            conn.execute(
                """UPDATE effective_annual_reports
                   SET availability='corrupt', decision_reasons_json=?,
                       decision_evidence_json=?, last_checked_at=?, updated_at=?
                   WHERE asset_id=?""",
                (
                    json.dumps(reasons, ensure_ascii=False),
                    canonical_json(evidence),
                    now,
                    now,
                    current.asset_id,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM effective_annual_reports WHERE asset_id=?",
                (current.asset_id,),
            ).fetchone()
        return AnnouncementAssetSchemaStore._effective_from_row(_require_row(updated))

    def mark_content_hash_invalid(
        self,
        content_hash: str,
        *,
        integrity_status: IntegrityStatus,
        reason: str,
    ) -> tuple[EffectiveAnnualReport, ...]:
        """Fail closed for every asset, version, and promotion gate sharing one blob."""

        if integrity_status in {IntegrityStatus.VALID, IntegrityStatus.UNCHECKED}:
            raise ValueError(
                "invalid content projection requires a failing integrity status"
            )
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            self._mark_content_hash_invalid_conn(
                conn,
                content_hash=str(content_hash),
                integrity_status=integrity_status,
                reason=str(reason),
                now=now,
            )
            rows = conn.execute(
                """SELECT * FROM effective_annual_reports
                   WHERE content_hash=? ORDER BY instrument_id, fiscal_year""",
                (str(content_hash),),
            ).fetchall()
        return tuple(AnnouncementAssetSchemaStore._effective_from_row(row) for row in rows)

    @staticmethod
    def _mark_content_hash_invalid_conn(
        conn: sqlite3.Connection,
        *,
        content_hash: str,
        integrity_status: IntegrityStatus,
        reason: str,
        now: str,
    ) -> None:
        conn.execute(
            """UPDATE official_document_blobs
               SET integrity_status=?, last_verified_at=?, updated_at=?
               WHERE content_hash=?""",
            (integrity_status.value, now, now, str(content_hash)),
        )
        conn.execute(
            """UPDATE official_attachment_versions
               SET integrity_status=?, error_code=?, updated_at=?
               WHERE content_hash=?""",
            (integrity_status.value, str(reason), now, str(content_hash)),
        )
        rows = conn.execute(
            """SELECT asset_id, decision_reasons_json, decision_evidence_json
               FROM effective_annual_reports WHERE content_hash=?""",
            (str(content_hash),),
        ).fetchall()
        for row in rows:
            reasons = _json_load(row["decision_reasons_json"], [])
            if str(reason) not in reasons:
                reasons.append(str(reason))
            evidence = _json_load(row["decision_evidence_json"], {})
            evidence["content_integrity_failure"] = {
                "status": integrity_status.value,
                "reason": str(reason),
                "observed_at": now,
            }
            conn.execute(
                """UPDATE effective_annual_reports
                   SET availability='corrupt', decision_reasons_json=?,
                       decision_evidence_json=?, last_checked_at=?, updated_at=?
                   WHERE asset_id=?""",
                (
                    json.dumps(reasons, ensure_ascii=False),
                    canonical_json(evidence),
                    now,
                    now,
                    row["asset_id"],
                ),
            )

    @staticmethod
    def _append_effective_decision_conn(
        conn: sqlite3.Connection,
        *,
        decision_id: str,
        decision_kind: EffectiveDecisionKind,
        prior: EffectiveAnnualReport | None,
        replacement: EffectiveAnnualReport | None,
        decision_state: EffectiveDecisionState,
        classifier_version: str,
        decision_policy_version: str,
        decision_reasons: Sequence[str],
        decision_evidence: Mapping[str, Any],
        activated_at: str,
        outbox_event_key: str,
        created_at: str,
    ) -> None:
        prior_source, prior_source_announcement_id = (
            EffectiveReportStore._legal_filing_identity_conn(conn, prior)
        )
        replacement_source, replacement_source_announcement_id = (
            EffectiveReportStore._legal_filing_identity_conn(conn, replacement)
        )
        conn.execute(
            """INSERT INTO official_annual_report_decisions(
                   decision_id, schema_version, instrument_id, fiscal_year,
                   decision_kind, predecessor_asset_id,
                   predecessor_source, predecessor_source_announcement_id,
                   predecessor_announcement_id, predecessor_attachment_id,
                   predecessor_version_id, predecessor_content_hash,
                   replacement_asset_id, replacement_source,
                   replacement_source_announcement_id,
                   replacement_announcement_id,
                   replacement_attachment_id, replacement_version_id,
                   replacement_content_hash, decision_state,
                   classifier_version, decision_policy_version,
                   decision_reasons_json, decision_evidence_json,
                   activated_at, outbox_event_key, created_at
               ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                        ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                decision_id,
                EFFECTIVE_DECISION_SCHEMA_VERSION,
                (
                    replacement.instrument_id
                    if replacement is not None
                    else _require_effective(prior).instrument_id
                ),
                int(
                    replacement.fiscal_year
                    if replacement is not None
                    else _require_effective(prior).fiscal_year
                ),
                decision_kind.value,
                None if prior is None else prior.asset_id,
                prior_source,
                prior_source_announcement_id,
                None if prior is None else prior.announcement_id,
                None if prior is None else prior.attachment_id,
                None if prior is None else prior.version_id,
                None if prior is None else prior.content_hash,
                None if replacement is None else replacement.asset_id,
                replacement_source,
                replacement_source_announcement_id,
                None if replacement is None else replacement.announcement_id,
                None if replacement is None else replacement.attachment_id,
                None if replacement is None else replacement.version_id,
                None if replacement is None else replacement.content_hash,
                decision_state.value,
                str(classifier_version),
                str(decision_policy_version),
                json.dumps(
                    [str(reason) for reason in decision_reasons],
                    ensure_ascii=False,
                ),
                canonical_json(decision_evidence),
                activated_at,
                outbox_event_key,
                created_at,
            ),
        )

    @staticmethod
    def _legal_filing_identity_conn(
        conn: sqlite3.Connection,
        report: EffectiveAnnualReport | None,
    ) -> tuple[str | None, str | None]:
        if report is None:
            return None, None
        row = conn.execute(
            """SELECT source, source_announcement_id
               FROM official_announcements WHERE announcement_id=?""",
            (report.announcement_id,),
        ).fetchone()
        if row is None:
            raise ValueError(
                "effective decision references an unknown legal filing: "
                f"{report.announcement_id}"
            )
        return str(row["source"]), str(row["source_announcement_id"])

    @staticmethod
    def _upsert_effective_conn(
        conn: sqlite3.Connection,
        report: EffectiveAnnualReport,
        *,
        now: str,
    ) -> None:
        conn.execute(
            _UPSERT_EFFECTIVE_SQL,
            (
                report.asset_id,
                EFFECTIVE_ANNUAL_REPORT_SCHEMA_VERSION,
                normalize_instrument_id(report.instrument_id),
                int(report.fiscal_year),
                report.report_period,
                report.announcement_id,
                report.attachment_id,
                report.version_id,
                report.content_hash,
                normalize_source(report.source),
                report.source_announcement_id,
                report.published_at,
                report.document_family,
                report.variant.value,
                1 if report.is_full_report else 0,
                report.classifier_version,
                report.decision_state.value,
                report.availability.value,
                report.predecessor_asset_id,
                report.pending_candidate_id,
                report.activated_at,
                report.last_checked_at,
                json.dumps(list(report.decision_reasons), ensure_ascii=False),
                canonical_json(report.decision_evidence),
                json.dumps(
                    [item.as_dict() for item in report.equivalent_source_filings],
                    ensure_ascii=False,
                    sort_keys=True,
                ),
                report.canonical_projection_policy_version,
                report.evidence_set_hash,
                report.visibility_state,
                now,
                now,
            ),
        )
