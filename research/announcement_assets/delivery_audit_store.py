"""Change events, job command audit, operational reports, bootstrap runs, and snapshot writes."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .models import (
    BOOTSTRAP_RUN_SCHEMA_VERSION,
    canonical_json,
    normalize_instrument_id,
    stable_id,
    utc_now_iso,
)
from .schema_store import (
    BootstrapRunIdentityError,
    _confirmed_missing_evidence_error,
    _decode_row,
    _json_load,
    _require_row,
)


class DeliveryAuditStore:
    """Change events, job command audit, operational reports, bootstrap runs, and snapshot writes."""

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    def append_change_event(
        self,
        *,
        event_key: str,
        event_type: str,
        instrument_id: str,
        fiscal_year: int,
        asset_id: str | None,
        predecessor_asset_id: str | None,
        content_hash: str | None,
        trigger_origin: str,
        dispatch_policy_version: str,
        payload: Mapping[str, Any] | None = None,
    ) -> int:
        origin = str(trigger_origin or "").strip()
        dispatch_version = str(dispatch_policy_version or "").strip()
        if not origin or origin == "unknown" or not dispatch_version:
            raise ValueError("change event origin and dispatch policy are required")
        with self._repo.transaction() as conn:
            conn.execute(
                """
                INSERT INTO official_asset_change_events(
                    event_key, event_type, instrument_id, fiscal_year, asset_id,
                    predecessor_asset_id, content_hash, trigger_origin,
                    dispatch_policy_version, payload_json, created_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_key) DO NOTHING
                """,
                (
                    event_key,
                    event_type,
                    normalize_instrument_id(instrument_id),
                    int(fiscal_year),
                    asset_id,
                    predecessor_asset_id,
                    content_hash,
                    origin,
                    dispatch_version,
                    canonical_json(payload or {}),
                    utc_now_iso(),
                ),
            )
            row = conn.execute(
                "SELECT event_id FROM official_asset_change_events WHERE event_key=?",
                (event_key,),
            ).fetchone()
        return int(_require_row(row)["event_id"])

    def list_change_events(
        self, *, after_event_id: int = 0, limit: int = 100
    ) -> list[dict[str, Any]]:
        with self._repo.connection() as conn:
            rows = conn.execute(
                """SELECT * FROM official_asset_change_events
                   WHERE event_id>? ORDER BY event_id LIMIT ?""",
                (max(0, int(after_event_id)), max(1, min(int(limit), 1000))),
            ).fetchall()
        return [_decode_row(row, json_fields=("payload_json",)) for row in rows]

    def append_job_command_audit(
        self,
        *,
        operation_id: str | None,
        command: str,
        principal: str,
        effective_permission: str,
        trigger_kind: str,
        config_version: str,
        request_fingerprint: str,
        payload: Mapping[str, Any] | None = None,
    ) -> int:
        with self._repo.transaction() as conn:
            cursor = conn.execute(
                """INSERT INTO official_asset_job_command_audit(
                       operation_id, command, principal, effective_permission,
                       trigger_kind, config_version, request_fingerprint,
                       payload_json, created_at
                   ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    operation_id,
                    str(command),
                    str(principal),
                    str(effective_permission),
                    str(trigger_kind),
                    str(config_version),
                    str(request_fingerprint),
                    canonical_json(payload or {}),
                    utc_now_iso(),
                ),
            )
        return int(cursor.lastrowid)

    def list_job_command_audit(
        self, *, operation_id: str | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if operation_id:
            clauses.append("operation_id=?")
            params.append(operation_id)
        params.append(max(1, min(int(limit), 1000)))
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self._repo.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM official_asset_job_command_audit"
                + where
                + " ORDER BY command_id DESC LIMIT ?",
                tuple(params),
            ).fetchall()
        return [_decode_row(row, json_fields=("payload_json",)) for row in rows]

    def persist_operational_report(
        self,
        *,
        report_kind: str,
        schema_version: str,
        config_fingerprint: str,
        status: str,
        generated_at: str,
        payload: Mapping[str, Any],
        operation_id: str | None = None,
        scope_key: str = "global",
        report_id: str | None = None,
    ) -> dict[str, Any]:
        """Persist one immutable, reloadable operational-report projection."""

        kind = str(report_kind or "").strip()
        version = str(schema_version or "").strip()
        fingerprint = str(config_fingerprint or "").strip()
        scope = str(scope_key or "global").strip()
        if not kind or not version or not fingerprint or not scope:
            raise ValueError("operational report identity fields are required")
        identity = report_id or stable_id(
            "announcement-asset-operational-report",
            kind,
            scope,
            str(operation_id or ""),
            str(generated_at),
            fingerprint,
        )
        created_at = utc_now_iso()
        encoded = canonical_json(payload)
        with self._repo.transaction() as conn:
            conn.execute(
                """INSERT OR IGNORE INTO official_asset_operational_reports(
                       report_id, schema_version, report_kind, operation_id,
                       scope_key, config_fingerprint, status, generated_at,
                       payload_json, created_at
                   ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    identity,
                    version,
                    kind,
                    operation_id,
                    scope,
                    fingerprint,
                    str(status),
                    str(generated_at),
                    encoded,
                    created_at,
                ),
            )
            row = conn.execute(
                "SELECT * FROM official_asset_operational_reports WHERE report_id=?",
                (identity,),
            ).fetchone()
        decoded = _decode_row(_require_row(row), json_fields=("payload_json",))
        if (
            decoded["schema_version"] != version
            or decoded["report_kind"] != kind
            or decoded["scope_key"] != scope
            or decoded["config_fingerprint"] != fingerprint
            or decoded["status"] != str(status)
            or decoded["generated_at"] != str(generated_at)
            or canonical_json(decoded["payload"]) != encoded
        ):
            raise ValueError("operational report identity collision")
        return decoded

    def list_operational_reports(
        self,
        *,
        report_kind: str | None = None,
        scope_key: str | None = None,
        operation_id: str | None = None,
        limit: int = 30,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if report_kind is not None:
            clauses.append("report_kind=?")
            params.append(str(report_kind))
        if scope_key is not None:
            clauses.append("scope_key=?")
            params.append(str(scope_key))
        if operation_id is not None:
            clauses.append("operation_id=?")
            params.append(str(operation_id))
        params.append(max(1, min(int(limit), 1000)))
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self._repo.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM official_asset_operational_reports"
                + where
                + " ORDER BY generated_at DESC, report_id DESC LIMIT ?",
                tuple(params),
            ).fetchall()
        return [_decode_row(row, json_fields=("payload_json",)) for row in rows]

    def create_or_resume_bootstrap_run(
        self,
        *,
        operation_id: str,
        universe_snapshot_id: str,
        scope: Mapping[str, Any],
        as_of: str,
        evidence_visibility_cutoff: str,
        query_fingerprint: str,
    ) -> tuple[dict[str, Any], bool]:
        """Persist and validate the immutable identity of a bootstrap run."""
        values = {
            "operation_id": str(operation_id or "").strip(),
            "universe_snapshot_id": str(universe_snapshot_id or "").strip(),
            "scope": dict(scope),
            "as_of": str(as_of or "").strip(),
            "evidence_visibility_cutoff": str(evidence_visibility_cutoff or "").strip(),
            "query_fingerprint": str(query_fingerprint or "").strip(),
        }
        if not all(
            (
                values["operation_id"],
                values["universe_snapshot_id"],
                values["as_of"],
                values["evidence_visibility_cutoff"],
                values["query_fingerprint"],
            )
        ):
            raise ValueError("bootstrap run identity fields are required")
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_bootstrap_runs WHERE operation_id=?",
                (values["operation_id"],),
            ).fetchone()
            created = row is None
            if row is not None:
                mismatches: list[str] = []
                if row["universe_snapshot_id"] != values["universe_snapshot_id"]:
                    mismatches.append("universe_snapshot_id")
                if row["as_of"] != values["as_of"]:
                    mismatches.append("as_of")
                if (
                    row["evidence_visibility_cutoff"]
                    != values["evidence_visibility_cutoff"]
                ):
                    mismatches.append("evidence_visibility_cutoff")
                if row["query_fingerprint"] != values["query_fingerprint"]:
                    mismatches.append("query_fingerprint")
                if canonical_json(_json_load(row["scope_json"], {})) != canonical_json(
                    values["scope"]
                ):
                    mismatches.append("scope")
                if mismatches:
                    raise BootstrapRunIdentityError(
                        "bootstrap run identity conflict: " + ",".join(mismatches)
                    )
            else:
                row = conn.execute(
                    """SELECT * FROM official_asset_bootstrap_runs
                       WHERE universe_snapshot_id=? AND as_of=?
                         AND query_fingerprint=?""",
                    (
                        values["universe_snapshot_id"],
                        values["as_of"],
                        values["query_fingerprint"],
                    ),
                ).fetchone()
                if row is not None:
                    return _decode_row(
                        row, json_fields=("scope_json", "checkpoint_json")
                    ), False
                conn.execute(
                    """INSERT INTO official_asset_bootstrap_runs(
                           operation_id, schema_version, universe_snapshot_id,
                           scope_json, as_of, evidence_visibility_cutoff,
                           query_fingerprint, status, checkpoint_json,
                           started_at, created_at, updated_at
                       ) VALUES(?, ?, ?, ?, ?, ?, ?, 'running', '{}', ?, ?, ?)""",
                    (
                        values["operation_id"],
                        BOOTSTRAP_RUN_SCHEMA_VERSION,
                        values["universe_snapshot_id"],
                        canonical_json(values["scope"]),
                        values["as_of"],
                        values["evidence_visibility_cutoff"],
                        values["query_fingerprint"],
                        now,
                        now,
                        now,
                    ),
                )
            row = conn.execute(
                "SELECT * FROM official_asset_bootstrap_runs WHERE operation_id=?",
                (values["operation_id"],),
            ).fetchone()
        return _decode_row(
            _require_row(row), json_fields=("scope_json", "checkpoint_json")
        ), created

    def get_bootstrap_run(self, operation_id: str) -> dict[str, Any] | None:
        with self._repo.connection() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_bootstrap_runs WHERE operation_id=?",
                (str(operation_id),),
            ).fetchone()
        return (
            None
            if row is None
            else _decode_row(row, json_fields=("scope_json", "checkpoint_json"))
        )

    def update_bootstrap_run(
        self,
        operation_id: str,
        *,
        status: str | None = None,
        checkpoint: Mapping[str, Any] | None = None,
        expected_query_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        """Persist progress without allowing a worker to change run identity."""
        allowed = {"running", "partial", "success", "blocked", "failed"}
        if status is not None and status not in allowed:
            raise ValueError("invalid bootstrap run status")
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM official_asset_bootstrap_runs WHERE operation_id=?",
                (str(operation_id),),
            ).fetchone()
            current = _require_row(row)
            if expected_query_fingerprint is not None and current[
                "query_fingerprint"
            ] != str(expected_query_fingerprint):
                raise BootstrapRunIdentityError(
                    "bootstrap query fingerprint does not match persisted run"
                )
            terminal = status in {"success", "blocked", "failed"}
            conn.execute(
                """UPDATE official_asset_bootstrap_runs
                   SET status=COALESCE(?, status), checkpoint_json=COALESCE(?, checkpoint_json),
                       completed_at=CASE WHEN ? THEN COALESCE(completed_at, ?) ELSE completed_at END,
                       updated_at=? WHERE operation_id=?""",
                (
                    status,
                    None if checkpoint is None else canonical_json(checkpoint),
                    int(terminal),
                    now,
                    now,
                    str(operation_id),
                ),
            )
            row = conn.execute(
                "SELECT * FROM official_asset_bootstrap_runs WHERE operation_id=?",
                (str(operation_id),),
            ).fetchone()
        return _decode_row(
            _require_row(row), json_fields=("scope_json", "checkpoint_json")
        )

    def upsert_universe_snapshot(self, snapshot: Mapping[str, Any]) -> dict[str, Any]:
        """Persist a versioned universe denominator and its freshness evidence."""
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            conn.execute(
                """
                INSERT INTO official_asset_universe_snapshots(
                    snapshot_id, schema_version, policy_version,
                    master_data_version, master_data_last_success_at,
                    snapshot_at, freshness_limit_seconds, status,
                    source_complete, indeterminate_count, eligible_count,
                    instrument_rows_json, indeterminate_rows_json, metadata_json,
                    paired_census_snapshot_id,
                    created_at, updated_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(snapshot_id) DO UPDATE SET
                    master_data_version=excluded.master_data_version,
                    master_data_last_success_at=excluded.master_data_last_success_at,
                    snapshot_at=excluded.snapshot_at,
                    freshness_limit_seconds=excluded.freshness_limit_seconds,
                    status=excluded.status,
                    source_complete=excluded.source_complete,
                    indeterminate_count=excluded.indeterminate_count,
                    eligible_count=excluded.eligible_count,
                    instrument_rows_json=excluded.instrument_rows_json,
                    indeterminate_rows_json=excluded.indeterminate_rows_json,
                    metadata_json=CASE
                        WHEN excluded.paired_census_snapshot_id IS NULL
                         AND official_asset_universe_snapshots.paired_census_snapshot_id
                             IS NOT NULL
                        THEN official_asset_universe_snapshots.metadata_json
                        ELSE excluded.metadata_json
                    END,
                    paired_census_snapshot_id=COALESCE(
                        excluded.paired_census_snapshot_id,
                        official_asset_universe_snapshots.paired_census_snapshot_id
                    ),
                    updated_at=excluded.updated_at
                """,
                (
                    snapshot["snapshot_id"],
                    snapshot.get("schema_version", "official_asset_universe.v1"),
                    snapshot["policy_version"],
                    snapshot.get("master_data_version"),
                    snapshot.get("master_data_last_success_at"),
                    snapshot["snapshot_at"],
                    int(snapshot["freshness_limit_seconds"]),
                    snapshot["status"],
                    int(bool(snapshot.get("source_complete"))),
                    len(snapshot.get("indeterminate", ())),
                    len(snapshot.get("instruments", ())),
                    canonical_json({"items": list(snapshot.get("instruments", ()))}),
                    canonical_json({"items": list(snapshot.get("indeterminate", ()))}),
                    canonical_json(snapshot.get("metadata", {})),
                    snapshot.get("paired_census_snapshot_id"),
                    now,
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM official_asset_universe_snapshots WHERE snapshot_id=?",
                (snapshot["snapshot_id"],),
            ).fetchone()
        return _decode_row(
            _require_row(row),
            json_fields=(
                "instrument_rows_json",
                "indeterminate_rows_json",
                "metadata_json",
            ),
        )

    def upsert_listed_security_census_snapshot(
        self, snapshot: Mapping[str, Any]
    ) -> dict[str, Any]:
        """Persist an independently sourced listed-security census."""

        now = utc_now_iso()
        with self._repo.transaction() as conn:
            conn.execute(
                """
                INSERT INTO official_asset_listed_security_census_snapshots(
                    census_snapshot_id, schema_version, source,
                    query_boundary_json, completeness_watermark, source_version,
                    snapshot_at, raw_payload_hash, status, instrument_rows_json,
                    metadata_json, created_at, updated_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(census_snapshot_id) DO UPDATE SET
                    source=excluded.source,
                    query_boundary_json=excluded.query_boundary_json,
                    completeness_watermark=excluded.completeness_watermark,
                    source_version=excluded.source_version,
                    snapshot_at=excluded.snapshot_at,
                    raw_payload_hash=excluded.raw_payload_hash,
                    status=excluded.status,
                    instrument_rows_json=excluded.instrument_rows_json,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                (
                    snapshot["census_snapshot_id"],
                    snapshot.get(
                        "schema_version", "official_listed_security_census.v1"
                    ),
                    snapshot["source"],
                    canonical_json(snapshot["query_boundary"]),
                    snapshot["completeness_watermark"],
                    snapshot["source_version"],
                    snapshot["snapshot_at"],
                    snapshot["raw_payload_hash"],
                    snapshot["status"],
                    canonical_json({"items": list(snapshot.get("instruments", ()))}),
                    canonical_json(snapshot.get("metadata", {})),
                    now,
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM official_asset_listed_security_census_snapshots "
                "WHERE census_snapshot_id=?",
                (snapshot["census_snapshot_id"],),
            ).fetchone()
        return _decode_row(
            _require_row(row),
            json_fields=(
                "query_boundary_json",
                "instrument_rows_json",
                "metadata_json",
            ),
        )

    def upsert_asset_coverage(
        self,
        *,
        universe_snapshot_id: str,
        instrument_id: str,
        status: str,
        as_of: str,
        fiscal_year: int | None = None,
        expected_fiscal_year: int | None = None,
        earliest_search_year: int | None = None,
        evidence_expires_at: str | None = None,
        last_reconciled_at: str | None = None,
        retry_at: str | None = None,
        evidence: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        if status == "confirmed_missing":
            evidence_mapping = dict(evidence or {})
            evidence_mapping.setdefault("evidence_expires_at", evidence_expires_at)
            evidence_expires_at = (
                evidence_expires_at
                or str(evidence_mapping.get("evidence_expires_at") or "").strip()
                or None
            )
            error = _confirmed_missing_evidence_error(
                evidence_mapping, evidence_expires_at
            )
            if error:
                raise ValueError(error)
            evidence = evidence_mapping
        now = utc_now_iso()
        with self._repo.transaction() as conn:
            conn.execute(
                """
                INSERT INTO official_asset_coverage(
                    universe_snapshot_id, instrument_id, fiscal_year, status,
                    as_of, expected_fiscal_year, earliest_search_year,
                    evidence_expires_at, last_reconciled_at, retry_at,
                    evidence_json, created_at, updated_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(universe_snapshot_id, instrument_id) DO UPDATE SET
                    fiscal_year=excluded.fiscal_year,
                    status=excluded.status,
                    as_of=excluded.as_of,
                    expected_fiscal_year=excluded.expected_fiscal_year,
                    earliest_search_year=excluded.earliest_search_year,
                    evidence_expires_at=excluded.evidence_expires_at,
                    last_reconciled_at=excluded.last_reconciled_at,
                    retry_at=excluded.retry_at,
                    evidence_json=excluded.evidence_json,
                    updated_at=excluded.updated_at
                """,
                (
                    universe_snapshot_id,
                    normalize_instrument_id(instrument_id),
                    fiscal_year,
                    status,
                    as_of,
                    expected_fiscal_year,
                    earliest_search_year,
                    evidence_expires_at,
                    last_reconciled_at,
                    retry_at,
                    canonical_json(evidence or {}),
                    now,
                    now,
                ),
            )
            row = conn.execute(
                """SELECT * FROM official_asset_coverage
                   WHERE universe_snapshot_id=? AND instrument_id=?""",
                (universe_snapshot_id, normalize_instrument_id(instrument_id)),
            ).fetchone()
        return _decode_row(_require_row(row), json_fields=("evidence_json",))
