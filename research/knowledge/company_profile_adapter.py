"""Read-only PIT adapter for Phase 1 annual company profile corpus.

Exposes ``kb.company_profile_annual.v1`` directly from
``company_profile_read_index.sqlite3`` and V3 JSON artifacts without invoking
LLMs, remote networks, or production database writes.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

KNOWLEDGE_MODULE_ID = "kb.company_profile_annual.v1"
KNOWLEDGE_SCHEMA_VERSION = "company_profile_knowledge.v1"
BUSINESS_PROFILE_COMPAT_SCHEMA_VERSION = "company_business_profile.v2"
READ_INDEX_FILENAME = "company_profile_read_index.sqlite3"
COMMON_CORE_NAMESPACE = "company_profile_common_core.v1"
DEFAULT_PHASE1_CORPUS_ROOT = Path("data") / "research" / "company_profile_research_v1_20261123"


def _normalize_iso_date(value: Any) -> Optional[str]:
    text = str(value or "").strip()[:10]
    if not text:
        return None
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError:
        return None


def _stable_hash(payload: Any) -> str:
    encoded = json.dumps(
        payload if payload is not None else {},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _extract_element_facts(elements: Dict[str, Any], key: str) -> List[Dict[str, Any]]:
    block = elements.get(key)
    if not isinstance(block, dict):
        return []
    raw_facts = block.get("facts")
    if not isinstance(raw_facts, list):
        return []
    results: List[Dict[str, Any]] = []
    for item in raw_facts:
        if not isinstance(item, dict):
            continue
        metrics = item.get("metrics") if isinstance(item.get("metrics"), list) else []
        results.append(
            {
                "fact_id": item.get("fact_id"),
                "element": key,
                "text": item.get("text"),
                "subject_scope": item.get("subject_scope"),
                "period": item.get("period"),
                "evidence_ids": list(item.get("evidence_ids") or []),
                "metrics": [m for m in metrics if isinstance(m, dict)],
                "uncertainty_reason": item.get("uncertainty_reason"),
            }
        )
    return results


def _compact_evidence(raw_evidence: Any, *, max_items: int = 40) -> List[Dict[str, Any]]:
    if not isinstance(raw_evidence, list):
        return []
    compact: List[Dict[str, Any]] = []
    for item in raw_evidence[:max_items]:
        if not isinstance(item, dict):
            continue
        compact.append(
            {
                "evidence_id": item.get("evidence_id") or item.get("id"),
                "page": item.get("page") or item.get("page_number"),
                "section": item.get("section") or item.get("heading"),
                "excerpt": str(item.get("excerpt") or item.get("quote") or "")[:300] or None,
                "source_anchor": item.get("anchor") or item.get("source_anchor"),
            }
        )
    return compact


class CompanyProfileKnowledgeAdapter:
    """Point-in-time read-only bridge to Phase 1 annual company profiles."""

    module_id = KNOWLEDGE_MODULE_ID

    def __init__(
        self,
        corpus_root: Optional[Path | str] = None,
        research_db_path: Optional[Path | str] = None,
    ) -> None:
        self.corpus_root = Path(corpus_root) if corpus_root is not None else DEFAULT_PHASE1_CORPUS_ROOT
        self.research_db_path = Path(research_db_path) if research_db_path is not None else None

    def _load_pit_commodity_exposures(
        self,
        instrument_id: str,
        cutoff: str,
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Read PIT company_commodity_exposures rows in strict read-only mode."""
        if self.research_db_path is None or not self.research_db_path.is_file():
            return [], [], []
        resolved = self.research_db_path.resolve()
        try:
            with sqlite3.connect(f"file:{resolved}?mode=ro", uri=True) as conn:
                conn.row_factory = sqlite3.Row
                has_tbl = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='company_commodity_exposures'"
                ).fetchone()
                if not has_tbl:
                    return [], [], []
                rows = conn.execute(
                    """
                    SELECT exposure_id, instrument_id, report_period, commodity_id,
                           exposure_role, direction, materiality, mapping_basis,
                           price_series_id, evidence_id, data_available_date,
                           confidence, review_status, effective_from, effective_to,
                           knowledge_from, knowledge_to, fact_ids_json, metadata_json
                    FROM company_commodity_exposures
                    WHERE UPPER(instrument_id) = ?
                      AND COALESCE(NULLIF(data_available_date, ''), NULLIF(knowledge_from, '')) IS NOT NULL
                      AND COALESCE(NULLIF(data_available_date, ''), NULLIF(knowledge_from, '')) <= ?
                      AND (effective_to IS NULL OR effective_to = '' OR effective_to >= ?)
                      AND (knowledge_to IS NULL OR knowledge_to = '' OR knowledge_to >= ?)
                    ORDER BY
                        CASE WHEN review_status = 'approved' THEN 0 ELSE 1 END,
                        COALESCE(confidence, 0) DESC,
                        exposure_id ASC
                    """,
                    (instrument_id, cutoff, cutoff, cutoff),
                ).fetchall()
        except sqlite3.Error:
            return [], [], []

        approved: List[Dict[str, Any]] = []
        candidates: List[Dict[str, Any]] = []
        executable: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            meta_raw = item.get("metadata_json")
            meta: Dict[str, Any] = {}
            if isinstance(meta_raw, str) and meta_raw:
                try:
                    parsed = json.loads(meta_raw)
                    if isinstance(parsed, dict):
                        meta = parsed
                except json.JSONDecodeError:
                    meta = {}
            item["metadata"] = meta
            review_status = str(item.get("review_status") or "")
            series_id = str(item.get("price_series_id") or "").strip() or None
            evidence_id = str(item.get("evidence_id") or "").strip() or None
            if review_status == "approved":
                approved.append(item)
                if series_id:
                    executable.append(
                        {
                            "exposure_id": item.get("exposure_id"),
                            "commodity_id": item.get("commodity_id"),
                            "exposure_role": item.get("exposure_role"),
                            "direction": item.get("direction") or "positive",
                            "price_series_id": series_id,
                            "revenue_series_id": series_id if item.get("exposure_role") == "revenue" else None,
                            "confidence": item.get("confidence"),
                            "evidence_id": evidence_id,
                            "data_available_date": item.get("data_available_date"),
                            "review_status": "approved",
                            "governance_tier": "approved",
                            "source": "approved_company_business_profile",
                            "market_data_family": "special_commodity",
                            "mention_count": int(meta.get("mention_count") or 0),
                        }
                    )
            elif review_status == "derived_from_v3_profile":
                candidates.append(item)
                if series_id and evidence_id:
                    executable.append(
                        {
                            "exposure_id": item.get("exposure_id"),
                            "commodity_id": item.get("commodity_id"),
                            "exposure_role": item.get("exposure_role"),
                            "direction": item.get("direction") or "positive",
                            "price_series_id": series_id,
                            "revenue_series_id": series_id if item.get("exposure_role") == "revenue" else None,
                            "confidence": item.get("confidence"),
                            "evidence_id": evidence_id,
                            "data_available_date": item.get("data_available_date"),
                            "review_status": "derived_from_v3_profile",
                            "governance_tier": "v3_profile_derived_evidence_backed",
                            "source": "v3_profile_commodity_bridge",
                            "market_data_family": "special_commodity",
                            "mention_count": int(meta.get("mention_count") or 0),
                        }
                    )
        return approved, candidates, executable

    @property
    def index_path(self) -> Path:
        return self.corpus_root / READ_INDEX_FILENAME

    def _connect_readonly(self) -> sqlite3.Connection:
        resolved = self.index_path.resolve()
        conn = sqlite3.connect(f"file:{resolved}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        return conn

    def _resolve_json_path(self, filename: str) -> Optional[Path]:
        if not filename:
            return None
        safe_name = Path(filename).name
        if safe_name != filename and "/" in filename:
            candidate = (self.corpus_root / filename).resolve()
            root_resolved = self.corpus_root.resolve()
            if root_resolved in candidate.parents and candidate.is_file():
                return candidate
        for candidate in (
            self.corpus_root / COMMON_CORE_NAMESPACE / safe_name,
            self.corpus_root / safe_name,
        ):
            if candidate.is_file():
                return candidate
        return None

    def get_profile_context(
        self,
        instrument_id: str,
        *,
        as_of_date: str,
        industry_membership: Optional[Dict[str, Any]] = None,
        include_evidence: bool = True,
    ) -> Dict[str, Any]:
        """Resolve the latest completed Phase 1 annual profile known on or before ``as_of_date``."""
        cutoff = _normalize_iso_date(as_of_date) or str(as_of_date)[:10]
        normalized_id = str(instrument_id or "").strip().upper()
        if not self.index_path.is_file():
            return self._not_ready(
                instrument_id=normalized_id,
                cutoff=cutoff,
                warning="company_profile_index_not_found",
                industry_membership=industry_membership,
                details={"index_path": str(self.index_path)},
            )

        try:
            with self._connect_readonly() as conn:
                rows = conn.execute(
                    """
                    SELECT
                        filename, source_sha256, parse_status, schema_version,
                        work_id, instrument_id, exchange, report_period,
                        fiscal_year, document_type, document_version,
                        review_status, is_enrichment, is_review_recovery,
                        has_independent_release, fact_count, metric_count,
                        non_null_metric_count, published_at,
                        effective_knowledge_date, audit_opinion_type
                    FROM record_files
                    WHERE UPPER(instrument_id) = ?
                    ORDER BY
                        COALESCE(fiscal_year, 0) DESC,
                        COALESCE(report_period, '') DESC,
                        COALESCE(effective_knowledge_date, SUBSTR(COALESCE(published_at, ''), 1, 10)) DESC,
                        is_review_recovery DESC,
                        has_independent_release DESC,
                        is_enrichment DESC,
                        COALESCE(work_id, '') DESC
                    """,
                    (normalized_id,),
                ).fetchall()
        except sqlite3.Error as exc:
            return self._not_ready(
                instrument_id=normalized_id,
                cutoff=cutoff,
                warning="company_profile_index_read_error",
                industry_membership=industry_membership,
                details={"error": str(exc)},
            )

        if not rows:
            return self._not_ready(
                instrument_id=normalized_id,
                cutoff=cutoff,
                warning="company_profile_not_found",
                industry_membership=industry_membership,
            )

        eligible: List[Tuple[str, sqlite3.Row]] = []
        excluded_dates: List[str] = []
        for row in rows:
            if row["review_status"] and str(row["review_status"]) not in {
                "completed",
                "completed_with_open_findings",
            }:
                continue
            eff_date = _normalize_iso_date(row["effective_knowledge_date"]) or _normalize_iso_date(
                row["published_at"]
            )
            if not eff_date:
                continue
            if eff_date <= cutoff:
                eligible.append((eff_date, row))
            else:
                excluded_dates.append(eff_date)

        if not eligible:
            return self._not_ready(
                instrument_id=normalized_id,
                cutoff=cutoff,
                warning="company_profile_pit_cutoff_excluded" if excluded_dates else "company_profile_not_available",
                industry_membership=industry_membership,
                details={
                    "excluded_future_count": len(excluded_dates),
                    "earliest_future_knowledge_date": min(excluded_dates) if excluded_dates else None,
                },
            )

        knowledge_date, selected = eligible[0]
        json_path = self._resolve_json_path(str(selected["filename"] or ""))
        if json_path is None:
            return self._not_ready(
                instrument_id=normalized_id,
                cutoff=cutoff,
                warning="company_profile_artifact_missing",
                industry_membership=industry_membership,
                details={
                    "work_id": selected["work_id"],
                    "filename": selected["filename"],
                    "effective_knowledge_date": knowledge_date,
                },
            )

        try:
            raw_record = json.loads(json_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            return self._not_ready(
                instrument_id=normalized_id,
                cutoff=cutoff,
                warning="company_profile_artifact_read_error",
                industry_membership=industry_membership,
                details={"filename": selected["filename"], "error": str(exc)},
            )

        return self._project_record(
            instrument_id=normalized_id,
            cutoff=cutoff,
            knowledge_date=knowledge_date,
            index_row=selected,
            raw_record=raw_record,
            industry_membership=industry_membership,
            include_evidence=include_evidence,
        )

    def _project_record(
        self,
        *,
        instrument_id: str,
        cutoff: str,
        knowledge_date: str,
        index_row: sqlite3.Row,
        raw_record: Dict[str, Any],
        industry_membership: Optional[Dict[str, Any]],
        include_evidence: bool,
    ) -> Dict[str, Any]:
        workpaper = raw_record.get("workpaper") if isinstance(raw_record.get("workpaper"), dict) else {}
        elements = workpaper.get("elements") if isinstance(workpaper.get("elements"), dict) else {}
        report = raw_record.get("report") if isinstance(raw_record.get("report"), dict) else {}

        business_structure = _extract_element_facts(elements, "business_structure")
        products_services = _extract_element_facts(elements, "products_services")
        revenue_model = _extract_element_facts(elements, "revenue_model")
        scale_and_mix = _extract_element_facts(elements, "scale_and_mix")
        operations_and_inputs = _extract_element_facts(elements, "operations_and_inputs")
        customers_channels_markets = _extract_element_facts(elements, "customers_channels_markets")
        operating_drivers = _extract_element_facts(elements, "operating_drivers")
        material_changes = _extract_element_facts(elements, "material_changes")

        segment_profiles: List[Dict[str, Any]] = []
        for fact in (*products_services, *scale_and_mix):
            if fact.get("subject_scope") == "business_segment" or fact.get("metrics"):
                segment_profiles.append(
                    {
                        "fact_id": fact.get("fact_id"),
                        "element": fact.get("element"),
                        "text": fact.get("text"),
                        "period": fact.get("period"),
                        "metrics": fact.get("metrics") or [],
                        "evidence_ids": fact.get("evidence_ids") or [],
                    }
                )

        all_operating_facts = [
            *operations_and_inputs,
            *operating_drivers,
        ]
        source_evidence = (
            _compact_evidence(workpaper.get("evidence")) if include_evidence else []
        )
        document_version = str(
            index_row["document_version"] or report.get("document_version") or ""
        )
        source_sha256 = str(index_row["source_sha256"] or "")
        work_id = str(index_row["work_id"] or raw_record.get("work_id") or "")
        report_period = str(index_row["report_period"] or report.get("report_period") or "")
        fiscal_year = index_row["fiscal_year"]
        published_at = index_row["published_at"] or report.get("published_at")
        fact_count = int(index_row["fact_count"] or len(business_structure) + len(products_services) + len(all_operating_facts))
        metric_count = int(index_row["metric_count"] or 0)

        profile_version = _stable_hash(
            {
                "module_id": KNOWLEDGE_MODULE_ID,
                "instrument_id": instrument_id,
                "work_id": work_id,
                "document_version": document_version,
                "source_sha256": source_sha256,
                "effective_knowledge_date": knowledge_date,
            }
        )[:24]
        lineage_hash = _stable_hash(
            {
                "profile_version": profile_version,
                "knowledge_date": knowledge_date,
                "cutoff": cutoff,
                "report_period": report_period,
                "source_sha256": source_sha256,
            }
        )

        approved_exp, candidate_exp, exec_mappings = self._load_pit_commodity_exposures(
            instrument_id, cutoff
        )
        all_exposures = [*approved_exp, *candidate_exp]
        return {
            "schema_version": BUSINESS_PROFILE_COMPAT_SCHEMA_VERSION,
            "knowledge_schema_version": KNOWLEDGE_SCHEMA_VERSION,
            "knowledge_module_id": KNOWLEDGE_MODULE_ID,
            "status": "ready",
            "market_link_status": "linked" if exec_mappings else "not_linked",
            "instrument_id": instrument_id,
            "data_available_cutoff": knowledge_date,
            "requested_as_of_date": cutoff,
            "effective_knowledge_date": knowledge_date,
            "published_at": published_at,
            "report_period": report_period,
            "fiscal_year": fiscal_year,
            "document_type": index_row["document_type"] or report.get("document_type") or "annual_report",
            "document_version": document_version,
            "work_id": work_id,
            "source_sha256": source_sha256,
            "source_schema_version": index_row["schema_version"] or raw_record.get("schema_version"),
            "industry_default_profile": dict(industry_membership) if isinstance(industry_membership, dict) else {},
            "company_specific_profile": {
                "business_regime": None,
                "business_structure": business_structure,
                "segments": segment_profiles,
                "products_services": products_services,
                "revenue_model": revenue_model,
                "scale_and_mix": scale_and_mix,
                "operating_facts": all_operating_facts,
                "operations_and_inputs": operations_and_inputs,
                "customers_channels_markets": customers_channels_markets,
                "operating_drivers": operating_drivers,
                "material_changes": material_changes,
                "activities": [],
                "value_chain_roles": [],
                "supply_chain_relationships": (
                    workpaper.get("supply_chain")
                    if isinstance(workpaper.get("supply_chain"), list)
                    else []
                ),
                "commodity_exposure_facts": all_exposures,
                "commodity_exposures": all_exposures,
            },
            "segment_profiles": segment_profiles,
            "approved_exposures": approved_exp,
            "candidate_exposures": candidate_exp,
            "candidate_facts": {},
            "exceptions": [],
            "profile_lifecycle": {
                "active_regime": None,
                "approved_regimes": [],
                "approved_events": [],
                "candidate_regimes": [],
                "candidate_events": [],
            },
            "executable_exposure_mappings": exec_mappings,
            "source_evidence": source_evidence,
            "source_lineage": {
                "corpus_root": str(self.corpus_root),
                "index_file": READ_INDEX_FILENAME,
                "artifact_filename": str(index_row["filename"] or ""),
                "work_id": work_id,
                "document_version": document_version,
                "source_sha256": source_sha256,
                "effective_knowledge_date": knowledge_date,
                "published_at": published_at,
                "fact_count": fact_count,
                "metric_count": metric_count,
            },
            "model_scores": {
                "score_version": "phase1_company_profile_knowledge.v1",
                "industry_model_score": 0.0,
                "company_model_score": 1.0 if fact_count > 0 else 0.0,
                "components": {
                    "fact_count": fact_count,
                    "metric_count": metric_count,
                    "segment_profile_count": len(segment_profiles),
                },
            },
            "model_recommendation": "company_profile_annual_v1",
            "conflicts": [],
            "warnings": [],
            "profile_version": profile_version,
            "lineage_hash": lineage_hash,
            "readiness": {
                "status": "ready",
                "approved_company_fact_count": fact_count,
                "approved_company_metric_count": metric_count,
                "approved_company_exposure_count": len(approved_exp),
                "derived_v3_exposure_count": len(candidate_exp),
                "active_business_regime_id": None,
                "approved_profile_event_count": len(material_changes),
                "industry_mapping_count": 1 if isinstance(industry_membership, dict) and industry_membership else 0,
                "executable_mapping_count": len(exec_mappings),
                "input_gaps": [],
            },
        }

    def _not_ready(
        self,
        *,
        instrument_id: str,
        cutoff: str,
        warning: str,
        industry_membership: Optional[Dict[str, Any]],
        details: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "schema_version": BUSINESS_PROFILE_COMPAT_SCHEMA_VERSION,
            "knowledge_schema_version": KNOWLEDGE_SCHEMA_VERSION,
            "knowledge_module_id": KNOWLEDGE_MODULE_ID,
            "status": "not_ready",
            "market_link_status": "not_applicable",
            "instrument_id": instrument_id,
            "data_available_cutoff": cutoff,
            "requested_as_of_date": cutoff,
            "effective_knowledge_date": None,
            "industry_default_profile": dict(industry_membership) if isinstance(industry_membership, dict) else {},
            "company_specific_profile": {
                "business_regime": None,
                "segments": [],
                "products_services": [],
                "operating_facts": [],
                "activities": [],
                "value_chain_roles": [],
                "supply_chain_relationships": [],
                "commodity_exposure_facts": [],
                "commodity_exposures": [],
            },
            "segment_profiles": [],
            "approved_exposures": [],
            "candidate_exposures": [],
            "candidate_facts": {},
            "exceptions": [],
            "profile_lifecycle": {
                "active_regime": None,
                "approved_regimes": [],
                "approved_events": [],
                "candidate_regimes": [],
                "candidate_events": [],
            },
            "executable_exposure_mappings": [],
            "source_evidence": [],
            "source_lineage": {
                "corpus_root": str(self.corpus_root),
                "index_file": READ_INDEX_FILENAME,
                **(details or {}),
            },
            "model_scores": {
                "score_version": "phase1_company_profile_knowledge.v1",
                "industry_model_score": 0.0,
                "company_model_score": 0.0,
                "components": {},
            },
            "model_recommendation": "industry_default",
            "conflicts": [],
            "warnings": [warning],
            "readiness": {
                "status": "not_ready",
                "approved_company_fact_count": 0,
                "approved_company_metric_count": 0,
                "approved_company_exposure_count": 0,
                "active_business_regime_id": None,
                "approved_profile_event_count": 0,
                "industry_mapping_count": 1 if isinstance(industry_membership, dict) and industry_membership else 0,
                "executable_mapping_count": 0,
                "input_gaps": [warning],
            },
        }
        payload["profile_version"] = _stable_hash(
            {"instrument_id": instrument_id, "cutoff": cutoff, "warning": warning}
        )[:24]
        payload["lineage_hash"] = _stable_hash(
            {"instrument_id": instrument_id, "cutoff": cutoff, "warning": warning, "details": details or {}}
        )
        return payload


__all__: Sequence[str] = [
    "CompanyProfileKnowledgeAdapter",
    "DEFAULT_PHASE1_CORPUS_ROOT",
    "KNOWLEDGE_MODULE_ID",
    "KNOWLEDGE_SCHEMA_VERSION",
    "READ_INDEX_FILENAME",
]
