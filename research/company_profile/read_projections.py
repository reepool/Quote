"""Read-only query, catalog, recovery-plan, enrichment-plan, and export service."""

from __future__ import annotations

import logging
import hashlib
import json
import re
import sqlite3
import threading
import sys
from collections import Counter
from collections.abc import Mapping, Sequence
from pathlib import Path
from research.company_profile.models import PRODUCTION_AUTHORIZATION
from research.company_profile.record_models import (
    COMMON_CORE_STORAGE_NAMESPACE,
    COMMON_CORE_WRITER_NAME,
    CompanyProfileRuntimeRecord,
    CompanyProfileRuntimeRecordV3,
    json_compatible,
)
from typing import Any

from .read_plans import (
    COMMODITY_EXPOSURE_READ_OWNER,
    PROFILE_SCHEMA_VERSION,
    _accepted_facts,
    _commodity_exposure_view,
    _dimension_view,
    _exclusive_export,
    _export_manifest,
    _gaps,
    _record_processing_identity,
    _record_sort_key,
    _reject_protected_export,
    _resolve_export_directory,
    _write_profile_export,
)
from .read_index import (
    _CompanyProfileReadIndex,
    _RECORD_FILE_COLUMNS,
    _REVIEWED_STATUSES,
    _normalize_exchange,
    _parse_record_file,
)
from .lifecycle_overlay import (
    classify_missing_reason,
    compute_lifecycle_overlays,
)
from .logical_view import (
    apply_catalog_overlay_filters,
    attach_profile_view_metadata,
    build_available_fiscal_years,
    build_profile_history_response,
    direct_profile_headers_from_rows,
    extract_overlay_inputs_from_headers,
    fiscal_year_from_period,
    is_work_id_superseded,
    promote_independent_release,
    record_audit_opinion_type,
    resolve_primary_anchor,
    validate_as_of_date,
    validate_catalog_filters,
)

logger = logging.getLogger("research.company_profile.reads")

def _get_runtime_adapter():
    facade = sys.modules.get('research.company_profile.reads')
    if facade is not None:
        return facade._RUNTIME_ADAPTER
    from . import reads
    return reads._RUNTIME_ADAPTER


class CompanyProfileReadService:
    """Load published common-core records into a researcher-facing template."""

    read_owner = COMMODITY_EXPOSURE_READ_OWNER

    def __init__(
        self,
        output_root: str | Path,
        *,
        stage4_chapters: Sequence[Any] = (),
        stage4_root: str | Path | None = None,
        protected_export_roots: Sequence[str | Path] = (),
        research_db: str | Path | None = None,
        db_dir: str | Path | None = None,
        quotes_db: str | Path | None = None,
        financials_db: str | Path | None = None,
    ) -> None:
        self.output_root = Path(output_root)
        self.research_db = research_db
        self.db_dir = db_dir
        self.quotes_db = quotes_db
        self.financials_db = financials_db
        self.namespace_root = self.output_root / COMMON_CORE_STORAGE_NAMESPACE
        self.stage4_chapters = tuple(stage4_chapters)
        self.stage4_root = None if stage4_root is None else Path(stage4_root)
        self.protected_export_roots = tuple(
            Path(path) for path in protected_export_roots
        )
        self._snapshot_lock = threading.Lock()
        self._validation_root: Path | None = None
        self._validation_adapter = None
        self._validation_schema = None
        self._validated_records: dict[Path, tuple[bytes, CompanyProfileRuntimeRecord | None]] = {}
        self._read_index_root: Path | None = None
        self._read_index_cache: _CompanyProfileReadIndex | None = None

    def _read_index(self) -> _CompanyProfileReadIndex:
        resolved_ns = self.namespace_root.resolve()
        if self._read_index_cache is None or self._read_index_root != resolved_ns:
            self._read_index_cache = _CompanyProfileReadIndex(
                self.namespace_root.parent, research_db=self.research_db,
            )
            self._read_index_root = resolved_ns
        return self._read_index_cache

    def ensure_index(self) -> dict[str, Any]:
        """Create or incrementally synchronize the derived per-root SQLite read index."""
        index = self._read_index()
        synced, removed = index.sync_with_details(create_if_empty=True)
        if removed:
            self._evict_removed_cached_records(removed)
        return index.stats(synced=synced)

    def find_reviewed_document_versions(self) -> dict[str, set[str]]:
        """Return {instrument_id: {document_version, ...}} for reviewed V3 records."""
        index = self._read_index()
        synced, removed = index.sync_with_details()
        if removed:
            self._evict_removed_cached_records(removed)
        if synced:
            try:
                return index.find_reviewed_document_versions()
            except sqlite3.Error as exc:
                logger.warning(
                    "company_profile read index query failed (%s); falling back to direct scan",
                    exc,
                )
        existing: dict[str, set[str]] = {}
        if not self.namespace_root.is_dir():
            return existing
        for path in self.namespace_root.glob("*.json"):
            if not path.is_file():
                continue
            try:
                st = path.stat()
            except OSError:
                continue
            row = _parse_record_file(path.name, path, st.st_size, st.st_mtime_ns, st.st_ino)
            if row is None:
                continue
            parse_status = row[5]
            work_id = row[7]
            instrument_id = row[8]
            document_version = row[13]
            review_status = row[14]
            if (
                parse_status == "valid_header"
                and review_status in _REVIEWED_STATUSES
                and work_id
                and instrument_id
                and document_version
            ):
                existing.setdefault(str(instrument_id).strip().upper(), set()).add(
                    str(document_version).strip()
                )
        return existing

    def query(
        self,
        instrument_ids: Sequence[str] = (),
        *,
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
    ) -> dict[str, Any]:
        requested = tuple(
            str(item).strip() for item in instrument_ids if str(item).strip()
        )
        if requested:
            records, _, _ = self._validated_records_for_instruments(requested)
        elif work_id:
            records, _, _, _ = self._validated_records_for_work_id(work_id)
        else:
            records, _ = self._validated_snapshot()
        return self._query(
            requested,
            processing_identity=processing_identity,
            work_id=work_id,
            records=records,
        )

    def _query(self, instrument_ids=(), *, processing_identity=None, work_id=None, records):
        requested = tuple(
            str(item).strip() for item in instrument_ids if str(item).strip()
        )
        profiles, missing = self._select_profiles(
            requested,
            processing_identity=processing_identity,
            work_id=work_id,
            records=records,
        )
        if profiles:
            state = "found"
        elif requested:
            state = "not_found"
        else:
            state = "idle"
        return {
            "action": "query",
            "state": state,
            "requested_instrument_ids": list(requested),
            "missing_instrument_ids": missing,
            "delivered": len(profiles),
            "profiles": profiles,
            "stage4_restricted_views": self._stage4_views(requested),
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
            "writer": COMMON_CORE_WRITER_NAME,
            "legacy_export_used": False,
        }

    def export(
        self,
        instrument_ids: Sequence[str] = (),
        export_directory: str | Path | None = None,
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
    ) -> dict[str, Any]:
        if export_directory is None or not str(export_directory).strip():
            raise ValueError("export directory is required")
        requested = tuple(
            str(item).strip() for item in instrument_ids if str(item).strip()
        )
        scoped_instruments: tuple[str, ...] | None = None
        if requested:
            records, versions, used_index = self._validated_records_for_instruments(
                requested, include_malformed_versions=True
            )
            if used_index:
                scoped_instruments = requested
        elif work_id:
            records, versions, used_index, resolved_inst = (
                self._validated_records_for_work_id(
                    work_id, include_malformed_versions=True
                )
            )
            if used_index:
                scoped_instruments = (resolved_inst,) if resolved_inst else ()
        else:
            records, versions = self._validated_snapshot()
        queried = self._query(
            requested,
            processing_identity=processing_identity,
            work_id=work_id,
            records=records,
        )
        profiles = list(queried.get("profiles") or [])
        views = list(queried.get("stage4_restricted_views") or [])
        target = _resolve_export_directory(Path(export_directory))
        _reject_protected_export(target, self.protected_export_roots)
        annual_profiles: list[dict[str, Any]] = []
        if any(profile.get("workpaper") for profile in profiles):
            selected = self._latest_by_instrument(
                processing_identity=processing_identity, work_id=work_id, records=records,
            )
            for profile in profiles:
                if not profile.get("workpaper"):
                    continue
                record = selected.get(profile["instrument_id"])
                base_record = record
                annual = self._research_profile_from_record(base_record, records=records) if isinstance(
                    base_record, CompanyProfileRuntimeRecordV3) else None
                if annual is not None and isinstance(base_record, CompanyProfileRuntimeRecordV3):
                    self._attach_view_metadata(annual, base_record, records=records)
                if record is not None and record.work_id != profile["work_id"]:
                    # A component-limited lineage may end in a stricter whole-
                    # fact restriction. Keep its actual hash-linked successor.
                    candidate = self._latest_by_instrument(work_id=profile["work_id"], include_enrichments=True,
                        records=records).get(profile["instrument_id"])
                    if (isinstance(candidate, CompanyProfileRuntimeRecordV3)
                        and isinstance(base_record, CompanyProfileRuntimeRecordV3)
                        and candidate.report == base_record.report
                        and annual["latest_reading_work_id"] == candidate.work_id):
                        record = candidate
                if (not isinstance(record, CompanyProfileRuntimeRecordV3)
                    or record.work_id != profile["work_id"]
                    or record.workpaper.model_dump(mode="json") != profile["workpaper"]):
                    raise ValueError("selected company-profile snapshot changed during export")
                annual_profiles.append(annual)
        profile_state = str(queried.get("state") or "idle")
        written: list[str] = []
        if profiles or views:
            # Re-read bytes, not typed/source validation. A concurrently edited,
            # added or removed record invalidates this export's input snapshot.
            if scoped_instruments is not None:
                current_versions = self._scoped_record_versions(scoped_instruments)
                if current_versions is None:
                    current_versions = self._record_versions()
            else:
                current_versions = self._record_versions()
            if current_versions != versions:
                raise ValueError("selected company-profile snapshot changed during export")
            with _exclusive_export(target):
                written.extend(_write_profile_export(target, profiles, annual_profiles=annual_profiles))
                manifest_path = target / "export_manifest.json"
                manifest = _export_manifest(
                    profiles=profiles,
                    views=views,
                    profile_state=profile_state,
                    files=[*written, str(manifest_path)],
                )
                manifest_path.write_text(
                    json.dumps(manifest, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
                written.append(str(manifest_path))
        if profiles or views:
            state = "completed"
        elif profile_state == "not_found":
            state = "not_found"
        else:
            state = "idle"
        return {
            **queried,
            "action": "export",
            "state": state,
            "profile_state": profile_state,
            "restricted_delivered": len(views),
            "export_directory": str(target),
            "files": written,
        }

    def _stage4_views(self, instrument_ids: Sequence[str]) -> list[dict[str, Any]]:
        return []

    def _attach_view_metadata(
        self,
        payload: dict[str, Any],
        root: CompanyProfileRuntimeRecordV3,
        *,
        records: Sequence[Any],
        as_of: str | None = None,
        include_evolution: bool = False,
        superseded: tuple[bool, str | None] | None = None,
        overlay: Mapping[str, Any] | None = None,
        available_fys: Sequence[int] | None = None,
    ) -> dict[str, Any]:
        return attach_profile_view_metadata(
            payload, root, output_root=self.output_root, records=records,
            read_index=self._read_index(), as_of=as_of,
            include_evolution=include_evolution, superseded=superseded,
            overlay=overlay, available_fys=available_fys,
            db_dir=self.db_dir, quotes_db=self.quotes_db, research_db=self.research_db,
        )

    def research_profile(
        self,
        instrument_id: str,
        *,
        fiscal_year: int | None = None,
        as_of: str | None = None,
        work_id: str | None = None,
        include_evolution: bool = False,
    ) -> dict[str, Any]:
        """API-safe content with exact same-report supplemental ancestry.

        Facts keep (reading_work_id, fact_id) identity. Later readings do not
        silently replace, reconcile or approve earlier facts or gap statements.
        """
        cutoff = validate_as_of_date(as_of)
        if work_id is not None and str(work_id).strip():
            records, _, _, resolved_inst = self._validated_records_for_work_id(str(work_id).strip())
            if resolved_inst is not None and resolved_inst != instrument_id:
                records = ()
        else:
            records, _, _ = self._validated_records_for_instruments(
                (instrument_id,),
                fiscal_year=fiscal_year,
                as_of=cutoff,
                prune_latest_fiscal_year=(fiscal_year is None and cutoff is None),
            )
        return self._research_profile(
            instrument_id, records=records, fiscal_year=fiscal_year,
            as_of=cutoff, work_id=work_id, include_evolution=include_evolution,
        )

    def _research_profile(
        self,
        instrument_id,
        *,
        records,
        fiscal_year: int | None = None,
        as_of: str | None = None,
        work_id: str | None = None,
        include_evolution: bool = False,
    ):
        cutoff = validate_as_of_date(as_of)
        if fiscal_year is not None or cutoff is not None or (work_id is not None and str(work_id).strip()):
            versions = {} if cutoff is not None else self._read_index().effective_versions({instrument_id})
            root = resolve_primary_anchor(
                records, instrument_id=instrument_id, versions=versions,
                record_identity_fn=_record_processing_identity,
                research_profile_fn=None if (work_id is not None and str(work_id).strip()) else self._research_profile_from_record,
                fiscal_year=fiscal_year, as_of=cutoff, work_id=work_id,
            )
            superseded = (
                is_work_id_superseded(
                    root, records, versions=versions,
                    record_identity_fn=_record_processing_identity, as_of=cutoff,
                )
                if root is not None and work_id is not None and str(work_id).strip()
                else None
            )
        else:
            root = self._latest_by_instrument(records=records).get(instrument_id)
            superseded = None
        if not isinstance(root, CompanyProfileRuntimeRecordV3):
            if cutoff is not None:
                raise FileNotFoundError("no annual-report company profile published as of requested date")
            raise FileNotFoundError("annual-report company profile not found")
        payload = self._research_profile_from_record(root, records=records)
        return self._attach_view_metadata(
            payload, root, records=records, as_of=cutoff,
            include_evolution=include_evolution, superseded=superseded,
        )

    def research_profiles(
        self,
        instrument_ids: Sequence[str],
        *,
        fiscal_year: int | None = None,
        as_of: str | None = None,
        include_evolution: bool = False,
    ) -> dict[str, Any]:
        """Read an explicit stock list with the single-stock graded projection.

        A missing local workpaper does not diagnose a failed run or absence of
        disclosure. This method neither schedules work nor changes the records.
        """
        if (isinstance(instrument_ids, (str, bytes)) or not 1 <= len(instrument_ids) <= 100
            or any(not isinstance(item, str) or not item.strip() for item in instrument_ids)):
            raise ValueError("annual-profile batch requires 1 to 100 nonempty stock IDs")
        cutoff = validate_as_of_date(as_of)
        requested = list(dict.fromkeys(item.strip() for item in instrument_ids))
        records, _, used_index = self._validated_records_for_instruments(
            requested,
            fiscal_year=fiscal_year,
            as_of=cutoff,
            prune_latest_fiscal_year=(fiscal_year is None and cutoff is None),
        )
        idx = self._read_index()
        fys_map = (
            idx.available_fiscal_years_for_instruments(requested, as_of=cutoff)
            if used_index
            else {code: build_available_fiscal_years(records, instrument_id=code, as_of=cutoff) for code in requested}
        )
        any_fys_map = (
            idx.available_fiscal_years_for_instruments(requested, as_of=None)
            if used_index and cutoff is not None
            else fys_map
        )
        if fiscal_year is not None or cutoff is not None:
            versions = {} if cutoff is not None else idx.effective_versions(set(requested))
            selected = {}
            for code in requested:
                anchor = resolve_primary_anchor(
                    records, instrument_id=code, versions=versions,
                    record_identity_fn=_record_processing_identity,
                    research_profile_fn=self._research_profile_from_record,
                    fiscal_year=fiscal_year, as_of=cutoff,
                )
                if anchor is not None:
                    selected[code] = anchor
        else:
            selected = self._latest_by_instrument(records=records)
        prof_versions = {
            code: (fiscal_year_from_period(rec.report.report_period), rec.report.document_version)
            for code, rec in selected.items()
            if isinstance(rec, CompanyProfileRuntimeRecordV3)
        }
        audit_opinions = {
            code: record_audit_opinion_type(rec)
            for code, rec in selected.items()
            if isinstance(rec, CompanyProfileRuntimeRecordV3)
        }
        overlays = compute_lifecycle_overlays(
            requested, output_root=self.output_root, as_of=cutoff,
            profile_versions=prof_versions,
            audit_opinions=audit_opinions,
            db_dir=self.db_dir, quotes_db=self.quotes_db, research_db=self.research_db,
        )
        profiles, missing, missing_entries = [], [], []
        for instrument_id in requested:
            record = selected.get(instrument_id)
            if isinstance(record, CompanyProfileRuntimeRecordV3):
                payload = self._research_profile_from_record(record, records=records)
                self._attach_view_metadata(
                    payload, record, records=records, as_of=cutoff,
                    include_evolution=include_evolution,
                    overlay=overlays.get(instrument_id.upper()),
                    available_fys=fys_map.get(instrument_id, []),
                )
                profiles.append(payload)
            else:
                missing.append(instrument_id)
                reason = classify_missing_reason(
                    as_of=cutoff,
                    has_any_profile=bool(any_fys_map.get(instrument_id)),
                    overlay=overlays.get(instrument_id.upper()),
                )
                missing_entries.append({"instrument_id": instrument_id, "reason": reason})
        return {
            "schema_version": "company_profile_research_batch.v1",
            "state": "partial" if profiles and missing else "found" if profiles else "not_found",
            "requested_instrument_ids": requested, "delivered": len(profiles),
            "profiles": profiles, "missing_instrument_ids": missing,
            "missing": missing_entries,
            "coverage_assessment": "selected_scope_only", "full_report_completeness": "not_assessed",
            "research_only": True, "production_authorization": PRODUCTION_AUTHORIZATION,
        }

    def research_profile_history(
        self, instrument_id: str, *, as_of: str | None = None
    ) -> dict[str, Any]:
        """Return multi-year & same-year revision timeline (0 LLM, strictly read-only)."""
        return build_profile_history_response(
            instrument_id, output_root=self.output_root, namespace_root=self.namespace_root,
            read_index=self._read_index(), evict_removed_fn=self._evict_removed_cached_records,
            record_columns=_RECORD_FILE_COLUMNS, parse_record_file_fn=_parse_record_file,
            as_of=as_of, db_dir=self.db_dir, quotes_db=self.quotes_db, research_db=self.research_db,
        )

    def research_profile_diff(
        self,
        instrument_id: str,
        *,
        from_fiscal_year: int | None = None,
        to_fiscal_year: int | None = None,
        from_work_id: str | None = None,
        to_work_id: str | None = None,
    ) -> dict[str, Any]:
        """Return immutable ``company_profile_evolution.v1`` diff (0 LLM, strictly read-only)."""
        from .evolution import load_profile_evolution_diff

        return load_profile_evolution_diff(
            self.output_root,
            instrument_id,
            from_fiscal_year=from_fiscal_year,
            to_fiscal_year=to_fiscal_year,
            from_work_id=from_work_id,
            to_work_id=to_work_id,
            read_index=self._read_index(),
        )

    def _research_profile_from_record(self, root: CompanyProfileRuntimeRecordV3, *, records=None) -> dict[str, Any]:
        """Project one selected base and its exact supplemental-reading chain."""
        from .workpaper import workpaper_elements
        from .workpaper_delivery import project_workpaper_delivery
        from .workpaper_enrichment import WorkpaperEnrichmentPlan, matches_enrichment_read_parent
        from .workpaper_review import ReviewRecoveryLink, plan_review_follow_up, workpaper_hash

        snapshot = (
            self._validated_records_for_instruments((root.report.instrument_id,))[0]
            if records is None
            else records
        )
        records = {root.work_id: root}
        candidates = []
        for record in snapshot:
            try:
                identity = _record_processing_identity(record)
                recovery = identity.get("workpaper_review_recovery")
                raw = recovery or identity.get("workpaper_enrichment")
                if raw and isinstance(record, CompanyProfileRuntimeRecordV3) and record.report == root.report:
                    if recovery and record.workpaper.quality_review is None:
                        continue  # An unreviewed restored original is not a successor.
                    model = ReviewRecoveryLink if recovery else WorkpaperEnrichmentPlan
                    candidates.append((model.model_validate(raw), record))
            except (OSError, ValueError):
                continue
        while candidates:
            remaining = []
            for plan, record in sorted(candidates, key=lambda item: (item[0].request_id, item[1].work_id)):
                base = records.get(plan.base_work_id)
                if base is None:
                    remaining.append((plan, record))
                elif plan.report == root.report and (
                    plan.base_workpaper_sha256 == workpaper_hash(base.workpaper)
                    or isinstance(plan, WorkpaperEnrichmentPlan)
                    and matches_enrichment_read_parent(base.workpaper, plan.base_workpaper_sha256)
                ):
                    records.setdefault(record.work_id, record)
            if len(remaining) == len(candidates):
                break
            candidates = remaining
        superseded = {
            _record_processing_identity(record)["workpaper_review_recovery"]["base_work_id"]: record.work_id
            for record in records.values() if _record_processing_identity(record).get("workpaper_review_recovery")
        }
        readings, facts, gaps, suggestions = [], [], [], []
        for record in records.values():
            paper = record.workpaper
            delivery = project_workpaper_delivery(paper)
            plan = _record_processing_identity(record).get("workpaper_enrichment")
            targeted = {t["element"] for t in plan["targets"]} if plan else set(workpaper_elements(paper))
            entries = [entry for entry in delivery["facts"] if entry["element"] in targeted]
            successor = superseded.get(record.work_id)
            if successor:
                entries = [{**entry, "fact": None, "prior_state": entry["state"], "state": "superseded",
                            "superseded_by_review_work_id": successor} for entry in entries]
            facts.extend({"reading_work_id": record.work_id, **entry} for entry in entries)
            historical = ({"active": not bool(successor), **({"superseded_by_review_work_id": successor} if successor else {})}
                          if superseded else {})
            gaps.extend({"reading_work_id": record.work_id, **historical, **gap} for gap in delivery["information_gaps"]
                        if gap["element"] in targeted or gap.get("source_request_id"))
            suggestions.extend({"reading_work_id": record.work_id, **historical, **item}
                               for item in delivery["suggested_acquisitions"]
                               if item["element"] in targeted or item.get("source_request_id"))
            cited = {eid for entry in entries for eid in entry["evidence_ids"]}
            recovery = _record_processing_identity(record).get("workpaper_review_recovery")
            follow_up = plan_review_follow_up(paper, record.workpaper_receipts)
            if successor:
                follow_up = {**follow_up, "state": "not_needed", "next_purpose": None, "resume_mode": None,
                             "max_new_logical_requests": 0, "candidate_ids": [], "reason": "superseded_by_review_successor"}
            readings.append({"work_id": record.work_id, "workpaper_sha256": workpaper_hash(paper),
                "enrichment": plan, "origin": paper.origin,
                **({"review_execution": "deferred"} if _record_processing_identity(record).get("workpaper_review_execution") == "deferred" else {}),
                **({"review_recovery": {key: value for key, value in recovery.items() if key != "prior_use_review"}} if recovery else {}),
                **({"superseded_by_review_work_id": successor} if successor else {}),
                "reading_scope": paper.reading_scope.model_dump(mode="json"),
                "limitations": list(paper.limitations),
                "generation": paper.generation.model_dump(mode="json") if paper.generation else None,
                "review_status": paper.quality_review.status if paper.quality_review else "not_reviewed",
                "review_follow_up": follow_up,
                "review_calls": [c.model_dump(mode="json") for c in paper.quality_review.calls] if paper.quality_review else [],
                **({"source_acquisition": delivery["source_acquisition"]} if delivery.get("source_acquisition") else {}),
                **({"review_execution_failure": paper.quality_review.execution_failure.model_dump(mode="json")}
                   if paper.quality_review and paper.quality_review.execution_failure else {}),
                "evidence": [e.model_dump(mode="json") for e in paper.evidence if e.evidence_id in cited]})
        for gap in gaps:
            if gap.get("active") is False:
                gap.update(supplemental_reading_work_ids=[], follow_up_state="superseded_by_review")
                continue
            gap["supplemental_reading_work_ids"] = list(dict.fromkeys(
                fact["reading_work_id"] for fact in facts
                if fact["reading_work_id"] not in {root.work_id, gap["reading_work_id"]} and fact["element"] == gap["element"]
                and fact["fact"] is not None))
            gap["follow_up_state"] = ("supplemented_not_fully_reassessed"
                                      if gap["supplemental_reading_work_ids"] else "no_supplement_yet")
        from .workpaper_enrichment import apply_enrichment_gap_decisions, apply_source_request_outcomes

        gap_errors = apply_source_request_outcomes(records, facts, gaps, suggestions, superseded)
        gap_errors.extend(apply_enrichment_gap_decisions(records, facts, gaps, suggestions, superseded))
        return {"schema_version": "company_profile_research_api.v1", "instrument_id": root.report.instrument_id,
            "report": root.report.model_dump(mode="json"), "base_work_id": root.work_id,
            "latest_reading_work_id": readings[-1]["work_id"], "readings": readings, "facts": facts,
            "information_gaps": gaps, "suggested_acquisitions": suggestions,
            **({"gap_follow_up_errors": gap_errors} if gap_errors else {}),
            "coverage_assessment": "selected_scope_only", "full_report_completeness": "not_assessed",
            "cross_reading_reconciliation": "not_assessed", "research_only": True,
            "production_authorization": PRODUCTION_AUTHORIZATION}

    def research_profile_index(
        self,
        *,
        instrument_id: str | None = None,
        exchange: str | None = None,
        review_status: str | None = None,
        fiscal_year: int | None = None,
        latest_only: bool = False,
        as_of: str | None = None,
        change_tier: str | None = None,
        freshness_status: str | None = None,
        listing_risk_status: str | None = None,
        audit_opinion_type: str | None = None,
        include_delisted: bool = True,
        limit: int | None = None,
        offset: int = 0,
    ) -> dict[str, Any]:
        """List saved profiles from indexed header metadata without projecting workpapers.

        Does not retain validated models on the reader. On steady state, reads
        zero JSON files from disk.
        """
        if offset < 0:
            raise ValueError("offset must be >= 0")
        if limit is not None and limit < 1:
            raise ValueError("limit must be >= 1")
        cutoff = validate_catalog_filters(
            as_of=as_of, change_tier=change_tier, freshness_status=freshness_status,
            listing_risk_status=listing_risk_status, audit_opinion_type=audit_opinion_type,
        )
        needs_overlay = bool(
            (freshness_status and freshness_status.strip())
            or (listing_risk_status and listing_risk_status.strip())
            or not include_delisted
        )
        sql_limit = None if needs_overlay else limit
        sql_offset = 0 if needs_overlay else offset
        index = self._read_index()
        synced, removed = index.sync_with_details()
        if removed:
            self._evict_removed_cached_records(removed)
        total: int
        items: list[dict[str, Any]]
        used_index = False
        if synced:
            try:
                total, items = index.list_profile_headers(
                    instrument_id=instrument_id,
                    exchange=exchange,
                    review_status=review_status,
                    fiscal_year=fiscal_year,
                    latest_only=latest_only,
                    as_of=cutoff,
                    change_tier=change_tier,
                    audit_opinion_type=audit_opinion_type,
                    include_metadata=needs_overlay,
                    limit=sql_limit,
                    offset=sql_offset,
                )
                used_index = True
            except sqlite3.Error as exc:
                logger.warning(
                    "company_profile read index query failed (%s); falling back to direct scan",
                    exc,
                )
        if not used_index:
            total, items = self._direct_profile_headers(
                instrument_id=instrument_id,
                exchange=exchange,
                review_status=review_status,
                fiscal_year=fiscal_year,
                latest_only=latest_only,
                as_of=cutoff,
                change_tier=change_tier,
                audit_opinion_type=audit_opinion_type,
                include_metadata=needs_overlay,
                limit=sql_limit,
                offset=sql_offset,
            )
        if needs_overlay and items:
            prof_versions, opinions = extract_overlay_inputs_from_headers(items)
            overlays = compute_lifecycle_overlays(
                [str(item["instrument_id"]) for item in items if item.get("instrument_id")],
                output_root=self.output_root, as_of=cutoff,
                profile_versions=prof_versions, audit_opinions=opinions,
                db_dir=self.db_dir, quotes_db=self.quotes_db, research_db=self.research_db,
            )
            total, items = apply_catalog_overlay_filters(
                items, overlays,
                freshness_status=freshness_status,
                listing_risk_status=listing_risk_status,
                include_delisted=include_delisted,
                limit=limit, offset=offset,
            )
        payload: dict[str, Any] = {
            "schema_version": "company_profile_research_index.v1",
            "state": "found" if total > 0 else "idle",
            "total": total,
            "profiles": items,
            "coverage_assessment": "selected_scope_only",
            "full_report_completeness": "not_assessed",
            "research_only": True,
            "production_authorization": PRODUCTION_AUTHORIZATION,
        }
        if limit is not None or offset > 0:
            payload["returned"] = len(items)
            payload["limit"] = limit
            payload["offset"] = offset
        return payload

    def _direct_profile_headers(
        self,
        *,
        instrument_id: str | None = None,
        exchange: str | None = None,
        review_status: str | None = None,
        fiscal_year: int | None = None,
        latest_only: bool = False,
        as_of: str | None = None,
        change_tier: str | None = None,
        audit_opinion_type: str | None = None,
        include_metadata: bool = False,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[int, list[dict[str, Any]]]:
        """Fallback direct file header scan when SQLite index cannot be written."""
        rows: list[tuple[Any, ...]] = []
        if self.namespace_root.is_dir():
            for path in sorted(self.namespace_root.glob("*.json")):
                if not path.is_file():
                    continue
                try:
                    st = path.stat()
                except OSError:
                    continue
                row = _parse_record_file(path.name, path, st.st_size, st.st_mtime_ns, st.st_ino)
                if row is not None:
                    rows.append(row)
        cutoff = validate_as_of_date(as_of)
        versions = (
            {}
            if (not latest_only or cutoff is not None)
            else self._read_index().effective_versions({r[8] for r in rows if r[5] == "valid_header"})
        )
        return direct_profile_headers_from_rows(
            rows,
            effective_versions=versions,
            instrument_id=instrument_id,
            exchange=exchange,
            review_status=review_status,
            fiscal_year=fiscal_year,
            latest_only=latest_only,
            as_of=cutoff,
            change_tier=change_tier,
            audit_opinion_type=audit_opinion_type,
            include_metadata=include_metadata,
            limit=limit,
            offset=offset,
            normalize_exchange_fn=_normalize_exchange,
        )

    def release_retained_validation(self) -> None:
        """Drop process-lifetime validated models after a read has finished."""
        with self._snapshot_lock:
            self._validated_records.clear()
            self._validation_root = None
            self._validation_adapter = None
            self._validation_schema = None

    def research_profile_catalog(self) -> dict[str, Any]:
        """List readable workpapers without inferring accuracy or completeness.

        Counts and gap elements come from the same graded projection as detail
        reads, including valid supplements; excluded payloads are never counted.
        """
        items = []
        records, _ = self._validated_snapshot()
        for instrument_id, record in sorted(self._latest_by_instrument(records=records).items()):
            if not isinstance(record, CompanyProfileRuntimeRecordV3):
                continue
            profile = self._research_profile_from_record(record, records=records)
            visible = [entry["fact"] for entry in profile["facts"] if entry["fact"] is not None]
            items.append({
                "instrument_id": instrument_id,
                "report": profile["report"],
                "base_work_id": profile["base_work_id"],
                "latest_reading_work_id": profile["latest_reading_work_id"],
                "visible_fact_count": len(visible),
                "visible_metric_count": sum(len(fact["metrics"]) for fact in visible),
                "fact_states": dict(sorted(Counter(entry["state"] for entry in profile["facts"]).items())),
                "readings": [{**{key: reading[key] for key in ("work_id", "origin", "review_status")},
                              **({"review_execution": reading["review_execution"]} if "review_execution" in reading else {})}
                             for reading in profile["readings"]],
                "information_gap_count": sum(gap.get("active", True) for gap in profile["information_gaps"]),
                "information_gap_elements": sorted({gap["element"] for gap in profile["information_gaps"] if gap.get("active", True)}),
                "suggested_acquisition_count": sum(item.get("active", True) for item in profile["suggested_acquisitions"]),
                "suggested_acquisition_elements": sorted({item["element"] for item in profile["suggested_acquisitions"] if item.get("active", True)}),
            })
        return {
            "schema_version": "company_profile_research_catalog.v1",
            "state": "found" if items else "idle",
            "total": len(items),
            "profiles": items,
            "coverage_assessment": "selected_scope_only",
            "full_report_completeness": "not_assessed",
            "research_only": True,
            "production_authorization": PRODUCTION_AUTHORIZATION,
        }

    def plan_review_recovery(self, instrument_id: str, *, request_id: str,
                             reading_work_id: str | None = None, source_recheck_policy: str | None = None,
                             saved_review_input: Mapping[str, Any] | None = None) -> dict[str, Any]:
        """Bind a review-only follow-up plan; never enqueue or expose raw replies."""
        from .workpaper_review import (plan_review_follow_up, workpaper_hash,
            CURRENT_DRAFT_REVIEW_POLICY, RECOVERED_REPAIR_POLICY, SAVED_REVIEW_RESUME_POLICY,
            SAVED_WIRE_FOLLOWUP_POLICY, current_review_binding)

        if saved_review_input is not None and source_recheck_policy not in {SAVED_REVIEW_RESUME_POLICY, SAVED_WIRE_FOLLOWUP_POLICY}:
            raise ValueError("saved review input requires its explicit consumption version")

        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", request_id):
            raise ValueError("invalid review recovery request_id")
        records, _, _ = self._validated_records_for_instruments((instrument_id,))
        current = self._research_profile(instrument_id, records=records)
        chosen = reading_work_id or current["latest_reading_work_id"]
        reading = next((item for item in current["readings"] if item["work_id"] == chosen), None)
        if reading is None:
            raise ValueError("review reading is outside the current same-report lineage")
        record = self._latest_by_instrument(work_id=chosen, include_enrichments=True, records=records).get(instrument_id)
        if (not isinstance(record, CompanyProfileRuntimeRecordV3)
            or record.report.model_dump(mode="json") != current["report"]
            or workpaper_hash(record.workpaper) != reading["workpaper_sha256"]):
            raise ValueError("review reading changed while planning")
        follow_up = (reading["review_follow_up"] if reading.get("superseded_by_review_work_id")
                     else plan_review_follow_up(record.workpaper, record.workpaper_receipts))
        if source_recheck_policy is not None:
            seed, resume, receipts = self._prepare_review_recovery(record, source_recheck_policy=source_recheck_policy,
                records=records, saved_review_input=saved_review_input)
            if source_recheck_policy == SAVED_WIRE_FOLLOWUP_POLICY:
                follow_up = {"state": "planned", "execution_started": False,
                    "resume_mode": SAVED_WIRE_FOLLOWUP_POLICY, "next_purpose": resume["next_purpose"],
                    "max_new_logical_requests": resume["max_new_logical_requests"],
                    "retained_stages": [{"purpose": r["purpose"], "request_id": r["request_id"],
                        "response_sha256": r["response_hash"]} for r in resume["receipts"]],
                    "original_draft_sha256": resume["original_draft_hash"],
                    "binding_status": "validated_saved_wires", "reason": SAVED_WIRE_FOLLOWUP_POLICY}
            elif source_recheck_policy == SAVED_REVIEW_RESUME_POLICY:
                follow_up = plan_review_follow_up(record.workpaper, record.workpaper_receipts,
                    source_recheck_policy=source_recheck_policy)
            elif source_recheck_policy == RECOVERED_REPAIR_POLICY:
                follow_up = plan_review_follow_up(record.workpaper, record.workpaper_receipts,
                    source_recheck_policy=source_recheck_policy)
                follow_up["batch_candidate_ids"] = sorted(f["fact_id"] for f in resume["repair_response"]["repaired_facts"])
            elif resume is not None:
                raise ValueError("explicit source recheck cannot reuse prior review opinions")
            else:
                follow_up = plan_review_follow_up(seed, receipts)
        return {"schema_version": "company_profile_review_recovery_plan.v1", "request_id": request_id,
            "state": follow_up["state"], "execution_started": False,
            "instrument_id": instrument_id, "report": current["report"], "reading_work_id": chosen,
            "workpaper_sha256": workpaper_hash(record.workpaper), "review_follow_up": follow_up,
            "research_only": True, "production_authorization": PRODUCTION_AUTHORIZATION,
            **({"source_recheck_policy": source_recheck_policy} if source_recheck_policy is not None else {}),
            **({"saved_review_input": dict(saved_review_input)} if saved_review_input is not None else {}),
            **({"current_review_binding": current_review_binding(seed)}
               if source_recheck_policy in {CURRENT_DRAFT_REVIEW_POLICY, RECOVERED_REPAIR_POLICY} else {})}

    def _prepare_review_recovery(self, record, *, source_recheck_policy=None, records=None, saved_review_input=None):
        from .workpaper_review import CURRENT_DRAFT_REVIEW_POLICY, RECOVERED_REPAIR_POLICY, ReviewRecoveryLink, prepare_review_recovery

        saved = _record_processing_identity(record)
        parent = None
        if source_recheck_policy in {None, RECOVERED_REPAIR_POLICY} and saved.get("source_recheck_policy") == CURRENT_DRAFT_REVIEW_POLICY:
            link = ReviewRecoveryLink.model_validate(saved.get("workpaper_review_recovery"))
            parent = self._latest_by_instrument(work_id=link.current_seed_work_id or link.base_work_id, include_enrichments=True,
                records=records).get(
                record.report.instrument_id)
        return prepare_review_recovery(record, source_recheck_policy=source_recheck_policy,
            current_draft_base=parent, saved_review_input=saved_review_input)

    def plan_enrichment(self, instrument_id: str, *, request_id: str, targets,
                        base_work_id: str | None = None) -> dict[str, Any]:
        """Bind questions to a readable version, without queuing or calling."""
        from .workpaper_enrichment import enrichment_plan_from_record

        records, _, _ = self._validated_records_for_instruments((instrument_id,))
        current = self._research_profile(instrument_id, records=records)
        from .workpaper_enrichment import EnrichmentTarget

        normalized_targets = [EnrichmentTarget.model_validate(t).model_dump(mode="json") for t in targets]
        prior = next((r["enrichment"] for r in current["readings"]
                      if r["enrichment"] and r["enrichment"]["request_id"] == request_id), None)
        if prior is not None:
            if prior["targets"] != normalized_targets or (base_work_id and prior["base_work_id"] != base_work_id):
                raise ValueError("enrichment request_id already names different questions or base")
            return {"state": "planned", "execution_started": False, "action": "enrich",
                "enrichment_plan": prior, "requires": ["explicit_model_and_finite_budget", "publication_write_permission"],
                "production_authorization": PRODUCTION_AUTHORIZATION}
        chosen = base_work_id or current["latest_reading_work_id"]
        if chosen not in {r["work_id"] for r in current["readings"]}:
            raise ValueError("base reading is outside the current same-report lineage")
        record = self._latest_by_instrument(work_id=chosen, include_enrichments=True, records=records)[instrument_id]
        plan = enrichment_plan_from_record(record, request_id=request_id, targets=normalized_targets)
        return {"state": "planned", "execution_started": False,
            "action": "enrich", "enrichment_plan": plan.model_dump(mode="json"),
            "requires": ["explicit_model_and_finite_budget", "publication_write_permission"],
            "production_authorization": PRODUCTION_AUTHORIZATION}

    def _select_profiles(
        self,
        instrument_ids: Sequence[str],
        *,
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
        records=None,
    ) -> tuple[list[dict[str, Any]], list[str]]:
        records = self._validated_snapshot()[0] if records is None else records
        latest = self._latest_by_instrument(
            processing_identity=processing_identity,
            work_id=work_id,
            records=records,
        )
        if instrument_ids:
            selected = [
                latest[instrument_id]
                for instrument_id in instrument_ids
                if instrument_id in latest
            ]
            missing = [
                instrument_id
                for instrument_id in instrument_ids
                if instrument_id not in latest
            ]
        else:
            selected = [latest[key] for key in sorted(latest)]
            missing = []
        if processing_identity is None and work_id is None:
            # Legacy single-reading queries keep their old selection. Only an
            # explicit component restriction opts into its exact linked successor.
            component_records = {}
            all_records = {}
            for candidate in records:
                all_records[candidate.work_id] = candidate
                if (isinstance(candidate, CompanyProfileRuntimeRecordV3) and (
                    candidate.workpaper.use_review and any(d.metric_restrictions or d.subject_scope_restriction
                                                           for d in candidate.workpaper.use_review.decisions)
                    or candidate.workpaper.quality_review and (
                        candidate.workpaper.quality_review.metric_limit_policy is not None
                        or candidate.workpaper.quality_review.subject_scope_limit_policy is not None)
                )):
                    component_records[candidate.work_id] = candidate
            if component_records:
                for index, base in enumerate(selected):
                    if isinstance(base, CompanyProfileRuntimeRecordV3) and any(c.report == base.report for c in component_records.values()):
                        lineage = self._research_profile_from_record(base, records=records)
                        if any(r["work_id"] in component_records for r in lineage["readings"]):
                            from .workpaper_review import workpaper_hash

                            successor = all_records.get(lineage["latest_reading_work_id"])
                            if (not isinstance(successor, CompanyProfileRuntimeRecordV3) or successor.report != base.report
                                or workpaper_hash(successor.workpaper) != lineage["readings"][-1]["workpaper_sha256"]):
                                raise ValueError("component-restricted lineage changed while querying")
                            selected[index] = successor
        return [self.render_profile(item) for item in selected], missing

    def _latest_by_instrument(
        self,
        *,
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
        include_enrichments: bool = False,
        records=None,
    ) -> dict[str, CompanyProfileRuntimeRecord]:
        latest: dict[str, CompanyProfileRuntimeRecord] = {}
        wanted_identity = (
            None if processing_identity is None else dict(processing_identity)
        )
        if records is None:
            if work_id:
                records = self._validated_records_for_work_id(work_id)[0]
            else:
                records = self._validated_snapshot()[0]
        versions = {}
        if not work_id:
            versions = self._read_index().effective_versions(
                {record.report.instrument_id for record in records}
            )
        for record in records:
            if (not include_enrichments and not work_id and wanted_identity is None and any(
                _record_processing_identity(record).get(key) for key in ("workpaper_enrichment", "workpaper_review_recovery"))):
                continue
            if work_id and record.work_id != work_id:
                continue
            if (
                wanted_identity is not None
                and _record_processing_identity(record) != wanted_identity
            ):
                continue
            instrument_id = record.report.instrument_id
            current = latest.get(instrument_id)
            if current is None or _record_sort_key(record, versions) > _record_sort_key(
                current, versions,
            ):
                latest[instrument_id] = record
        if not include_enrichments and work_id is None and wanted_identity is None:
            for instrument_id, root in list(latest.items()):
                latest[instrument_id] = promote_independent_release(
                    root,
                    records,
                    research_profile_fn=self._research_profile_from_record,
                    record_identity_fn=_record_processing_identity,
                )
        return latest

    def _evict_removed_cached_records(self, removed_filenames: Sequence[str]) -> None:
        if not removed_filenames:
            return
        removed_set = set(removed_filenames)
        with self._snapshot_lock:
            for cached_path in list(self._validated_records):
                if cached_path.name in removed_set:
                    self._validated_records.pop(cached_path, None)

    def _validate_paths(
        self,
        paths: Sequence[Path],
        *,
        removed_filenames: Sequence[str] = (),
    ) -> tuple[tuple[CompanyProfileRuntimeRecord, ...], dict[Path, bytes | None]]:
        """Read and strictly Pydantic-validate ONLY the specified paths, reusing identical digests."""
        with self._snapshot_lock:
            root, adapter = self.namespace_root.resolve(), _get_runtime_adapter()
            schema = getattr(adapter, "validator", None)
            if (
                root != self._validation_root
                or adapter is not self._validation_adapter
                or schema is not self._validation_schema
            ):
                self._validated_records.clear()
                self._validation_root, self._validation_adapter = root, adapter
                self._validation_schema = schema
            if removed_filenames:
                removed_set = set(removed_filenames)
                for cached_path in list(self._validated_records):
                    if cached_path.name in removed_set:
                        self._validated_records.pop(cached_path, None)
            records: list[CompanyProfileRuntimeRecord] = []
            versions: dict[Path, bytes | None] = {}
            for path in paths:
                if not path.is_file():
                    self._validated_records.pop(path, None)
                    continue
                try:
                    raw = path.read_bytes()
                except OSError:
                    versions[path] = None
                    continue
                digest = hashlib.sha256(raw).digest()
                versions[path] = digest
                cached = self._validated_records.get(path)
                if cached is not None and cached[0] == digest:
                    record = cached[1]
                else:
                    try:
                        record = adapter.validate_json(raw)
                    except ValueError:
                        record = None  # Preserve local malformed/source-invalid isolation.
                    self._validated_records[path] = (digest, record)
                if record is not None:
                    records.append(record.model_copy(deep=True))
            return tuple(records), versions

    def _validated_records_for_instruments(
        self,
        instrument_ids: Sequence[str],
        *,
        include_malformed_versions: bool = False,
        fiscal_year: int | None = None,
        as_of: str | None = None,
        prune_latest_fiscal_year: bool = False,
    ) -> tuple[tuple[CompanyProfileRuntimeRecord, ...], dict[Path, bytes | None], bool]:
        index = self._read_index()
        synced, removed = index.sync_with_details()
        if not synced:
            records, versions = self._validated_snapshot()
            return records, versions, False
        return self._validated_records_for_instruments_synced(
            index,
            instrument_ids,
            removed_filenames=removed,
            include_malformed_versions=include_malformed_versions,
            fiscal_year=fiscal_year,
            as_of=as_of,
            prune_latest_fiscal_year=prune_latest_fiscal_year,
        )

    def _validated_records_for_instruments_synced(
        self,
        index: _CompanyProfileReadIndex,
        instrument_ids: Sequence[str],
        *,
        removed_filenames: Sequence[str] = (),
        include_malformed_versions: bool = False,
        fiscal_year: int | None = None,
        as_of: str | None = None,
        prune_latest_fiscal_year: bool = False,
    ) -> tuple[tuple[CompanyProfileRuntimeRecord, ...], dict[Path, bytes | None], bool]:
        try:
            filenames = index.filenames_for_instruments(
                instrument_ids,
                fiscal_year=fiscal_year,
                as_of=as_of,
                prune_latest_fiscal_year=prune_latest_fiscal_year,
            )
            malformed = (
                index.malformed_or_unreadable_filenames()
                if include_malformed_versions
                else []
            )
        except sqlite3.Error as exc:
            logger.warning(
                "company_profile read index lookup failed (%s); falling back to direct snapshot",
                exc,
            )
            records, versions = self._validated_snapshot()
            return records, versions, False
        paths = [self.namespace_root / fn for fn in filenames]
        records, versions = self._validate_paths(
            paths, removed_filenames=removed_filenames
        )
        if include_malformed_versions:
            for fn in malformed:
                mpath = self.namespace_root / fn
                if mpath in versions or not mpath.exists():
                    continue
                try:
                    versions[mpath] = hashlib.sha256(mpath.read_bytes()).digest()
                except OSError:
                    versions[mpath] = None
        return records, versions, True

    def _validated_records_for_work_id(
        self,
        work_id: str,
        *,
        include_malformed_versions: bool = False,
    ) -> tuple[tuple[CompanyProfileRuntimeRecord, ...], dict[Path, bytes | None], bool, str | None]:
        index = self._read_index()
        synced, removed = index.sync_with_details()
        if not synced:
            records, versions = self._validated_snapshot()
            return records, versions, False, None
        try:
            instrument_id = index.instrument_for_work_id(work_id)
        except sqlite3.Error as exc:
            logger.warning(
                "company_profile read index work_id lookup failed (%s); falling back to direct snapshot",
                exc,
            )
            records, versions = self._validated_snapshot()
            return records, versions, False, None
        if instrument_id is None:
            if removed:
                self._evict_removed_cached_records(removed)
            return (), {}, True, None
        records, versions, used_index = self._validated_records_for_instruments_synced(
            index,
            (instrument_id,),
            removed_filenames=removed,
            include_malformed_versions=include_malformed_versions,
        )
        return records, versions, used_index, instrument_id

    def _scoped_record_versions(
        self, instrument_ids: Sequence[str]
    ) -> dict[Path, bytes | None] | None:
        index = self._read_index()
        synced, removed = index.sync_with_details()
        if removed:
            self._evict_removed_cached_records(removed)
        if not synced:
            return None
        try:
            filenames = sorted(
                set(index.filenames_for_instruments(instrument_ids))
                | set(index.malformed_or_unreadable_filenames())
            )
        except sqlite3.Error:
            return None
        versions: dict[Path, bytes | None] = {}
        for fn in filenames:
            path = self.namespace_root / fn
            if not path.is_file():
                continue
            try:
                versions[path] = hashlib.sha256(path.read_bytes()).digest()
            except OSError:
                versions[path] = None
        return versions

    def _validated_snapshot(self):
        """Read current bytes; reuse strict validation only for identical content.

        Entries belong to this exact namespace and compiled validation policy.
        Keep only the latest observed version of each readable file, including
        source-invalid results. Never expose the retained mutable model graph.
        """
        with self._snapshot_lock:
            root, adapter = self.namespace_root.resolve(), _get_runtime_adapter()
            schema = getattr(adapter, "validator", None)
            if (root != self._validation_root or adapter is not self._validation_adapter
                or schema is not self._validation_schema):
                self._validated_records.clear()
                self._validation_root, self._validation_adapter = root, adapter
                self._validation_schema = schema
            records, versions, current = [], {}, {}
            for path in self.namespace_root.glob("*.json"):
                if not path.is_file():
                    continue
                try:
                    raw = path.read_bytes()
                except OSError:
                    versions[path] = None
                    continue
                digest = hashlib.sha256(raw).digest()
                versions[path] = digest
                cached = self._validated_records.get(path)
                if cached is not None and cached[0] == digest:
                    record = cached[1]
                else:
                    try:
                        record = adapter.validate_json(raw)
                    except ValueError:
                        record = None  # Preserve local malformed/source-invalid isolation.
                current[path] = (digest, record)
                if record is not None:
                    records.append(record.model_copy(deep=True))
            self._validated_records = current
            return tuple(records), versions

    def _record_versions(self):
        versions = {}
        for path in self.namespace_root.glob("*.json"):
            if not path.is_file():
                continue
            try:
                versions[path] = hashlib.sha256(path.read_bytes()).digest()
            except OSError:
                versions[path] = None
        return versions

    def render_profile(self, record: CompanyProfileRuntimeRecord) -> dict[str, Any]:
        checkpoint = self._load_checkpoint(record.work_id)
        accepted = _accepted_facts(checkpoint)
        gaps = _gaps(record, checkpoint)
        assessment = record.assessment
        dimensions = [
            _dimension_view(assessment.principal_business),
            _dimension_view(assessment.products_services),
            _dimension_view(assessment.revenue_model),
        ]
        knowledge_time = next(
            (
                str(item.get("knowledge_time") or "")
                for item in accepted
                if item.get("knowledge_time")
            ),
            record.report.published_at,
        )
        profile = {
            "schema_version": PROFILE_SCHEMA_VERSION,
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "storage_namespace": record.storage_namespace,
            "writer": record.writer,
            "work_id": record.work_id,
            "instrument_id": record.report.instrument_id,
            "report": json_compatible(record.report),
            "freshness": {
                "report_period": record.report.report_period,
                "published_at": record.report.published_at,
                "document_version": record.report.document_version,
                "knowledge_time": knowledge_time,
            },
            "core_complete": assessment.core_complete,
            "dimensions": dimensions,
            "accepted_facts": accepted,
            "gaps": gaps,
            "evidence_gap_codes": list(record.evidence_gap_codes),
            "commodity_exposure": _commodity_exposure_view(
                report=record.report,
                checkpoint=checkpoint,
                knowledge_time=knowledge_time,
            ),
        }
        if isinstance(record, CompanyProfileRuntimeRecordV3):
            from .workpaper import extraction_calls, workpaper_elements, render_workpaper, WORKPAPER_FOCUSED_REVIEW_POLICY
            from .workpaper_delivery import project_workpaper_delivery
            from .workpaper_review import initial_review_models

            profile["schema_version"] = "company_profile_common_core_profile.v3"
            profile["workpaper"] = record.workpaper.model_dump(mode="json")
            delivery = project_workpaper_delivery(record.workpaper)
            profile["workpaper_raw_for_audit"] = True
            profile["workpaper_delivery"] = delivery
            profile["workpaper_markdown"] = render_workpaper(record.workpaper, delivery=delivery)
            review = record.workpaper.quality_review
            profile["workpaper_status"] = (
                "model_reviewed_pending_verification"
                if review is not None and review.status == "completed"
                else "review_limited_pending_verification"
                if review is not None else "pending_verification"
            )
            profile["workpaper_receipts"] = list(record.workpaper_receipts)
            elements = workpaper_elements(record.workpaper)
            facts = [fact for element in elements.values() for fact in element.facts]
            generation = record.workpaper.generation
            extraction_models = (
                list(dict.fromkeys(c.model for c in extraction_calls(generation) if c.model))
                if generation else []
            )
            extraction_model_summary = (
                " + ".join(extraction_models)
                if len(extraction_models) > 1
                else (generation.extraction.model if generation else None)
            )
            review_models = initial_review_models(review)
            review_model_summary = (
                " + ".join(review_models)
                if len(review_models) > 1
                else (review_models[0] if review_models else None)
            )
            profile["workpaper_summary"] = {
                "origin": record.workpaper.origin,
                "business_description": "\n".join(e["fact"]["text"] for e in delivery["facts"]
                                                  if e["element"] == "business_structure" and e["fact"] is not None),
                "fact_count": len(facts),
                "metric_count": sum(len(f.metrics) for f in facts),
                "element_fact_counts": {name: len(element.facts) for name, element in elements.items()},
                "review_status": review.status if review else None,
                "open_finding_count": sum(f.resolution != "corrected_pending_trust" for f in review.findings) if review else None,
                "extraction_model": extraction_model_summary,
                **({"extraction_models": extraction_models} if generation and generation.extraction_phases else {}),
                "review_model": review_model_summary,
                **({"review_models": review_models}
                   if len(review_models) > 1 or (review is not None and review.policy_version == WORKPAPER_FOCUSED_REVIEW_POLICY)
                   else {}),
                "delivery_counts": delivery["counts"],
                "delivery_pending_review_count": delivery["pending_review_count"],
                **{f"delivery_{key}_count": value for key, value in delivery["counts"].items()},
            }
            has_subject_gaps = any(entry.get("subject_scope_gap") for entry in delivery["facts"])
            if has_subject_gaps or any(entry.get("metric_gaps") for entry in delivery["facts"]):
                visible = [entry["fact"] for entry in delivery["facts"] if entry["fact"] is not None]
                profile["workpaper_summary"].update(
                    fact_count=len(visible), metric_count=sum(len(fact["metrics"]) for fact in visible),
                    metric_gaps=[{"fact_id": entry["fact_id"], "element": entry["element"], **gap}
                                 for entry in delivery["facts"] for gap in entry.get("metric_gaps", [])],
                )
            if has_subject_gaps:
                profile["workpaper_summary"].update(
                    element_fact_counts={name: sum(entry["element"] == name and entry["fact"] is not None
                                                  for entry in delivery["facts"]) for name in elements},
                    subject_scope_gaps=[{"fact_id": entry["fact_id"], "element": entry["element"],
                                         **entry["subject_scope_gap"]}
                                        for entry in delivery["facts"] if entry.get("subject_scope_gap")],
                )
        return profile

    def _load_checkpoint(self, work_id: str) -> dict[str, Any]:
        path = self.namespace_root / "checkpoints" / f"{work_id}.json"
        if not path.is_file():
            return {}
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return {}
        return payload if isinstance(payload, dict) else {}
