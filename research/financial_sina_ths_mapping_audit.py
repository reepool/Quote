"""Audit bounded Sina/THS financial field mappings against sample payloads."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

import pandas as pd

from research.financial_fact_aliases import describe_financial_numeric_fact_name
from research.financial_sina_ths_mapping_rules import (
    CANONICAL_COMPARISON_BLOCKING_SOURCES,
    CANONICAL_COMPARISON_TOLERANCE_OVERRIDES,
    FINANCIAL_STATEMENT_AMOUNT_TYPES,
    IDENTITY_SPECS,
    MACHINE_REVIEW_APPROVED,
    MACHINE_REVIEW_HUMAN,
    MACHINE_REVIEW_MORE_EVIDENCE,
    MACHINE_REVIEW_REJECTED,
    MANUAL_REJECTION_KEYS,
    MANUAL_RESOLUTIONS,
    PER_SHARE_FIELD_HINTS,
    REPORT_PERIOD_ALIASES,
    STATEMENT_TYPE_BY_FAMILY,
    _apply_machine_review_statuses,
    _build_unit_review,
    _compare_values,
    _field_entry_from_lookup,
    _field_key,
    _first_float,
    _generate_pair_candidates,
    _generate_source_mapping_candidates,
    _normalize_report_period,
    _propose_standard_field_key,
    _right_matches_by_left,
    _source_field_lookup,
    _to_float,
)
from research.financial_source_field_mapping import (
    MAPPING_VERSION,
    get_financial_source_field_mappings,
)
from research.providers.akshare_financial_statements import (
    AkshareFinancialStatementsProvider,
)


def parse_csv(raw: Optional[str]) -> List[str]:
    if not raw:
        return []
    return [part.strip() for part in str(raw).split(",") if part.strip()]


def audit_sina_ths_financial_mapping_sample(
    sample: Dict[str, Any],
    *,
    profile: str,
    report_period: Optional[str] = None,
    absolute_tolerance: float = 1.0,
    relative_tolerance: float = 1e-6,
    mapping_version: str = MAPPING_VERSION,
) -> Dict[str, Any]:
    """Audit one bounded sample across Sina, THS, CNInfo, and Eastmoney sources."""
    if not isinstance(sample, dict):
        raise ValueError("sample must be a JSON object")

    period = _normalize_report_period(
        report_period or sample.get("report_period") or sample.get("report_date")
    )
    if period is None:
        raise ValueError("report_period is required")

    normalized_sources = {
        source_name: _normalize_source_payload(source_payload, report_period=period)
        for source_name, source_payload in sample.get("sources", {}).items()
        if isinstance(source_payload, dict)
    }
    mappings = get_financial_source_field_mappings(
        profile=profile,
        mapping_version=mapping_version,
    )
    mapping_rows = [
        _audit_mapping(
            mapping,
            normalized_sources=normalized_sources,
            absolute_tolerance=absolute_tolerance,
            relative_tolerance=relative_tolerance,
        )
        for mapping in mappings
    ]
    identity_checks = {
        source_name: _audit_identity_checks(
            source_payload,
            absolute_tolerance=absolute_tolerance,
            relative_tolerance=relative_tolerance,
        )
        for source_name, source_payload in normalized_sources.items()
    }
    source_field_values = _source_field_values_by_source(normalized_sources)
    generated_mapping_candidates = _generate_source_mapping_candidates(
        source_field_values,
        absolute_tolerance=absolute_tolerance,
        relative_tolerance=relative_tolerance,
    )
    local_standard_field_candidates = _build_local_standard_field_candidates(
        profile=profile,
        source_field_values=source_field_values,
        generated_mapping_candidates=generated_mapping_candidates,
    )
    canonical_values = _canonical_values_by_source(normalized_sources)
    canonical_field_matches = _canonical_field_matches_by_source(normalized_sources)
    canonical_comparisons = _compare_canonical_values(
        canonical_values,
        baseline_source="sina_report",
        absolute_tolerance=absolute_tolerance,
        relative_tolerance=relative_tolerance,
    )
    summary = _build_summary(
        mapping_rows=mapping_rows,
        normalized_sources=normalized_sources,
        identity_checks=identity_checks,
        canonical_comparisons=canonical_comparisons,
    )

    return {
        "status": "passed" if not summary["blocking_issue_count"] else "needs_review",
        "instrument_id": sample.get("instrument_id"),
        "report_period": period,
        "profile": profile,
        "mapping_version": mapping_version,
        "tolerance": {
            "absolute_tolerance": absolute_tolerance,
            "relative_tolerance": relative_tolerance,
        },
        "field_counts": {
            source_name: source_payload["field_count"]
            for source_name, source_payload in normalized_sources.items()
        },
        "source_field_values": source_field_values,
        "generated_mapping_candidates": generated_mapping_candidates,
        "local_standard_field_candidates": local_standard_field_candidates,
        "canonical_values": canonical_values,
        "canonical_field_matches": canonical_field_matches,
        "canonical_comparisons": canonical_comparisons,
        "mapping_audit": mapping_rows,
        "identity_checks": identity_checks,
        "summary": summary,
    }


def _normalize_source_payload(
    payload: Dict[str, Any],
    *,
    report_period: str,
) -> Dict[str, Any]:
    statements = {
        statement_type: _normalize_statement_rows(
            payload.get(statement_type),
            report_period=report_period,
        )
        for statement_type in ("balance_sheet", "profit_sheet", "cash_flow_sheet")
    }
    numeric_facts = [
        fact for fact in payload.get("numeric_facts", []) if isinstance(fact, dict)
    ]
    source_fields = set()
    for statement in statements.values():
        source_fields.update(
            field
            for field in statement
            if field not in {"ths_metrics", *REPORT_PERIOD_ALIASES}
            and not field.endswith("__single")
            and not field.endswith("__yoy")
            and not field.endswith("__mom")
            and not field.endswith("__single_yoy")
        )
    for fact in numeric_facts:
        source_fields.add(
            str(fact.get("fact_name") or fact.get("canonical_fact_name") or "")
        )
    source_fields.discard("")
    return {
        "statements": statements,
        "numeric_facts": numeric_facts,
        "source_fields": sorted(source_fields),
        "field_count": len(source_fields),
    }


def _normalize_statement_rows(
    raw_rows: Any,
    *,
    report_period: str,
) -> Dict[str, Any]:
    if raw_rows is None:
        return {}
    rows = raw_rows if isinstance(raw_rows, list) else [raw_rows]
    if not rows:
        return {}
    dataframe = pd.DataFrame([row for row in rows if isinstance(row, dict)])
    if dataframe.empty:
        return {}
    provider = AkshareFinancialStatementsProvider()
    indexed = provider._index_statement_rows(dataframe)
    return indexed.get(report_period, {})


def _audit_mapping(
    mapping: Any,
    *,
    normalized_sources: Dict[str, Dict[str, Any]],
    absolute_tolerance: float,
    relative_tolerance: float,
) -> Dict[str, Any]:
    statement_type = STATEMENT_TYPE_BY_FAMILY.get(mapping.statement_family)
    sina_value = _value_from_statement(
        normalized_sources.get("sina_report"),
        statement_type=statement_type,
        field_name=mapping.sina_field,
    )
    ths_value = _value_from_statement(
        normalized_sources.get("ths_report"),
        statement_type=statement_type,
        field_name=mapping.ths_metric,
    )
    comparison = _compare_values(
        sina_value,
        ths_value,
        absolute_tolerance=absolute_tolerance,
        relative_tolerance=relative_tolerance,
    )
    status = comparison["status"]
    if not mapping.approved_for_core:
        status = "not_approved_for_core"
    elif sina_value is None or ths_value is None:
        status = "missing_source_value"

    return {
        "canonical_fact": mapping.canonical_fact,
        "statement_family": mapping.statement_family,
        "profile": mapping.profile,
        "sina_field": mapping.sina_field,
        "ths_metric": mapping.ths_metric,
        "relationship": mapping.relationship,
        "source_unit": mapping.source_unit,
        "canonical_unit": mapping.canonical_unit,
        "unit_multiplier": mapping.unit_multiplier,
        "value_type": mapping.value_type,
        "approved_for_core": mapping.approved_for_core,
        "rejection_reason": mapping.rejection_reason,
        "sina_value": sina_value,
        "ths_value": ths_value,
        "comparison": comparison,
        "status": status,
    }


def _value_from_statement(
    source_payload: Optional[Dict[str, Any]],
    *,
    statement_type: Optional[str],
    field_name: str,
) -> Optional[float]:
    if not source_payload or statement_type is None:
        return None
    statement = source_payload.get("statements", {}).get(statement_type, {})
    return _to_float(statement.get(field_name))


def _source_field_values_by_source(
    normalized_sources: Dict[str, Dict[str, Any]],
) -> Dict[str, List[Dict[str, Any]]]:
    return {
        source_name: _source_field_values_for_source(source_payload)
        for source_name, source_payload in normalized_sources.items()
    }


def _source_field_values_for_source(
    source_payload: Dict[str, Any],
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for statement_type, statement in source_payload.get("statements", {}).items():
        for field_name, raw_value in statement.items():
            if field_name == "ths_metrics" or "__" in field_name:
                continue
            numeric = _to_float(raw_value)
            if numeric is None:
                continue
            metadata = describe_financial_numeric_fact_name(field_name)
            rows.append(
                {
                    "statement_type": statement_type,
                    "field_name": field_name,
                    "value": numeric,
                    "canonical_fact_name": metadata.get("canonical_fact_name"),
                    "canonical_semantic": metadata.get("canonical_semantic"),
                    "canonical_unit": metadata.get("canonical_unit"),
                    "unit_review_status": (
                        "known_unit"
                        if metadata.get("canonical_unit")
                        else "requires_unit_review"
                    ),
                }
            )
    return sorted(
        rows,
        key=lambda item: (
            str(item.get("statement_type") or ""),
            str(item.get("field_name") or ""),
        ),
    )


def _build_local_standard_field_candidates(
    *,
    profile: str,
    source_field_values: Dict[str, List[Dict[str, Any]]],
    generated_mapping_candidates: Dict[str, Any],
) -> Dict[str, Any]:
    """Build local standard-field candidates anchored on the Sina/THS intersection."""
    pair_candidates = generated_mapping_candidates.get("candidate_pairs", {})
    sina_ths = pair_candidates.get("sina_report__ths_report", [])
    eastmoney_by_sina = _right_matches_by_left(
        pair_candidates.get("sina_report__eastmoney_report", [])
    )
    eastmoney_by_ths = _right_matches_by_left(
        pair_candidates.get("ths_report__eastmoney_report", [])
    )
    source_lookup = _source_field_lookup(source_field_values)
    clusters = []
    for item in sina_ths:
        statement_type = item.get("left_statement_type")
        sina_key = _field_key(
            "sina_report",
            statement_type,
            item.get("left_field_name"),
        )
        ths_key = _field_key(
            "ths_report",
            statement_type,
            item.get("right_field_name"),
        )
        eastmoney_keys = sorted(
            {
                *eastmoney_by_sina.get(sina_key, set()),
                *eastmoney_by_ths.get(ths_key, set()),
            }
        )
        sources = {
            "sina_report": [_field_entry_from_lookup(source_lookup, sina_key)],
            "ths_report": [_field_entry_from_lookup(source_lookup, ths_key)],
        }
        eastmoney_entries = [
            _field_entry_from_lookup(source_lookup, key)
            for key in eastmoney_keys
            if key in source_lookup
        ]
        if eastmoney_entries:
            sources["eastmoney_report"] = eastmoney_entries

        unit_review = _build_unit_review(sources)
        canonical_names = sorted(
            {
                str(entry.get("canonical_fact_name"))
                for rows in sources.values()
                for entry in rows
                if entry.get("canonical_fact_name")
            }
        )
        review_status = (
            "known_canonical_candidate"
            if item.get("semantic_status") == "same_known_canonical"
            else "requires_semantic_review"
        )
        proposed_key = _propose_standard_field_key(
            canonical_names=canonical_names,
            statement_type=statement_type,
            ths_field=item.get("right_field_name"),
            eastmoney_entries=eastmoney_entries,
        )
        clusters.append(
            {
                "standard_field_key_candidate": proposed_key,
                "statement_type": statement_type,
                "profile": profile,
                "review_status": review_status,
                "approved_for_local_standard": False,
                "relationship_candidate": item.get("relationship_candidate"),
                "canonical_fact_candidates": canonical_names,
                "unit_review": unit_review,
                "sources": sources,
                "evidence": {
                    "sina_ths": item,
                    "eastmoney_match_count": len(eastmoney_entries),
                },
            }
        )
    clusters = _apply_machine_review_statuses(clusters)
    clusters.sort(
        key=lambda item: (
            str(item.get("statement_type") or ""),
            str(item.get("standard_field_key_candidate") or ""),
        )
    )
    return {
        "basis": "sina_ths_intersection_with_eastmoney_enrichment",
        "summary": {
            "candidate_count": len(clusters),
            "known_canonical_candidate_count": sum(
                1 for item in clusters if item["review_status"] == "known_canonical_candidate"
            ),
            "requires_semantic_review_count": sum(
                1 for item in clusters if item["review_status"] == "requires_semantic_review"
            ),
            "with_eastmoney_match_count": sum(
                1 for item in clusters if "eastmoney_report" in item["sources"]
            ),
            "known_unit_match_count": sum(
                1 for item in clusters if item["unit_review"]["status"] == "known_units_match"
            ),
            "requires_unit_review_count": sum(
                1 for item in clusters if item["unit_review"]["status"] != "known_units_match"
            ),
            "machine_approved_candidate_count": sum(
                1
                for item in clusters
                if item["machine_review"]["status"] == MACHINE_REVIEW_APPROVED
            ),
            "human_review_required_count": sum(
                1
                for item in clusters
                if item["machine_review"]["status"] == MACHINE_REVIEW_HUMAN
            ),
            "needs_more_evidence_count": sum(
                1
                for item in clusters
                if item["machine_review"]["status"] == MACHINE_REVIEW_MORE_EVIDENCE
            ),
        },
        "candidates": clusters,
    }


def _canonical_values_by_source(
    normalized_sources: Dict[str, Dict[str, Any]],
) -> Dict[str, Dict[str, float]]:
    return {
        source_name: _canonical_values_for_source(source_payload)
        for source_name, source_payload in normalized_sources.items()
    }


def _canonical_values_for_source(source_payload: Dict[str, Any]) -> Dict[str, float]:
    values: Dict[str, float] = {}
    for statement in source_payload.get("statements", {}).values():
        for field_name, raw_value in statement.items():
            if field_name == "ths_metrics" or "__" in field_name:
                continue
            numeric = _to_float(raw_value)
            if numeric is None:
                continue
            metadata = describe_financial_numeric_fact_name(field_name)
            canonical_name = metadata.get("canonical_fact_name")
            if canonical_name:
                values.setdefault(canonical_name, numeric)
    for fact in source_payload.get("numeric_facts", []):
        canonical_name = str(fact.get("canonical_fact_name") or "").strip()
        numeric = _to_float(fact.get("fact_value"))
        if canonical_name and numeric is not None:
            values.setdefault(canonical_name, numeric)
    return dict(sorted(values.items()))


def _canonical_field_matches_by_source(
    normalized_sources: Dict[str, Dict[str, Any]],
) -> Dict[str, Dict[str, List[Dict[str, Any]]]]:
    return {
        source_name: _canonical_field_matches_for_source(source_payload)
        for source_name, source_payload in normalized_sources.items()
    }


def _canonical_field_matches_for_source(
    source_payload: Dict[str, Any],
) -> Dict[str, List[Dict[str, Any]]]:
    matches: Dict[str, List[Dict[str, Any]]] = {}
    for statement_type, statement in source_payload.get("statements", {}).items():
        for field_name, raw_value in statement.items():
            if field_name == "ths_metrics" or "__" in field_name:
                continue
            numeric = _to_float(raw_value)
            if numeric is None:
                continue
            metadata = describe_financial_numeric_fact_name(field_name)
            canonical_name = metadata.get("canonical_fact_name")
            if not canonical_name:
                continue
            matches.setdefault(canonical_name, []).append(
                {
                    "statement_type": statement_type,
                    "field_name": field_name,
                    "value": numeric,
                    "canonical_semantic": metadata.get("canonical_semantic"),
                    "canonical_unit": metadata.get("canonical_unit"),
                }
            )
    for fact in source_payload.get("numeric_facts", []):
        canonical_name = str(fact.get("canonical_fact_name") or "").strip()
        numeric = _to_float(fact.get("fact_value"))
        if not canonical_name or numeric is None:
            continue
        matches.setdefault(canonical_name, []).append(
            {
                "statement_type": fact.get("statement_family"),
                "field_name": fact.get("fact_name"),
                "value": numeric,
                "canonical_semantic": None,
                "canonical_unit": fact.get("canonical_unit") or fact.get("unit"),
            }
        )
    return {
        canonical_name: rows
        for canonical_name, rows in sorted(matches.items())
    }


def _compare_canonical_values(
    canonical_values: Dict[str, Dict[str, float]],
    *,
    baseline_source: str,
    absolute_tolerance: float,
    relative_tolerance: float,
) -> List[Dict[str, Any]]:
    baseline = canonical_values.get(baseline_source, {})
    comparisons: List[Dict[str, Any]] = []
    for source_name, values in canonical_values.items():
        if source_name == baseline_source:
            continue
        for canonical_fact in sorted(set(baseline) & set(values)):
            source_tolerance = _canonical_comparison_tolerance(
                source_name,
                absolute_tolerance=absolute_tolerance,
                relative_tolerance=relative_tolerance,
            )
            comparison = _compare_values(
                baseline[canonical_fact],
                values[canonical_fact],
                absolute_tolerance=source_tolerance["absolute_tolerance"],
                relative_tolerance=source_tolerance["relative_tolerance"],
            )
            comparisons.append(
                {
                    "baseline_source": baseline_source,
                    "other_source": source_name,
                    "canonical_fact": canonical_fact,
                    "blocking_for_local_core": (
                        source_name in CANONICAL_COMPARISON_BLOCKING_SOURCES
                    ),
                    "baseline_value": baseline[canonical_fact],
                    "other_value": values[canonical_fact],
                    "absolute_tolerance": source_tolerance["absolute_tolerance"],
                    "relative_tolerance": source_tolerance["relative_tolerance"],
                    **comparison,
                }
            )
    return comparisons


def _canonical_comparison_tolerance(
    source_name: str,
    *,
    absolute_tolerance: float,
    relative_tolerance: float,
) -> Dict[str, float]:
    override = CANONICAL_COMPARISON_TOLERANCE_OVERRIDES.get(source_name, {})
    return {
        "absolute_tolerance": max(
            absolute_tolerance,
            float(override.get("absolute_tolerance", absolute_tolerance)),
        ),
        "relative_tolerance": max(
            relative_tolerance,
            float(override.get("relative_tolerance", relative_tolerance)),
        ),
    }


def _audit_identity_checks(
    source_payload: Dict[str, Any],
    *,
    absolute_tolerance: float,
    relative_tolerance: float,
) -> Dict[str, Any]:
    combined_fields: Dict[str, Any] = {}
    for statement in source_payload.get("statements", {}).values():
        combined_fields.update(statement)

    checks = {}
    for check_name, spec in IDENTITY_SPECS.items():
        left = _first_float(combined_fields, spec["total_assets"])
        liabilities = _first_float(combined_fields, spec["total_liabilities"])
        equity_total = _first_float(combined_fields, spec["equity_total"])
        if left is None or liabilities is None or equity_total is None:
            checks[check_name] = {"status": "insufficient_components"}
            continue
        right = liabilities + equity_total
        checks[check_name] = {
            **_compare_values(
                left,
                right,
                absolute_tolerance=absolute_tolerance,
                relative_tolerance=relative_tolerance,
            ),
            "left_value": left,
            "right_value": right,
            "components": {
                "total_liabilities": liabilities,
                "equity_total": equity_total,
            },
        }
    return checks


def _build_summary(
    *,
    mapping_rows: List[Dict[str, Any]],
    normalized_sources: Dict[str, Dict[str, Any]],
    identity_checks: Dict[str, Any],
    canonical_comparisons: List[Dict[str, Any]],
) -> Dict[str, Any]:
    approved_rows = [row for row in mapping_rows if row["approved_for_core"]]
    approved_passed = [row for row in approved_rows if row["status"] == "passed"]
    rejected_rows = [row for row in mapping_rows if not row["approved_for_core"]]
    value_mismatches = [
        row for row in approved_rows if row["status"] == "value_mismatch"
    ]
    missing_values = [
        row for row in approved_rows if row["status"] == "missing_source_value"
    ]
    identity_failures = [
        {"source": source, "check": check_name, **check}
        for source, checks in identity_checks.items()
        for check_name, check in checks.items()
        if check.get("status") == "value_mismatch"
    ]
    canonical_mismatches = [
        item for item in canonical_comparisons if item.get("status") == "value_mismatch"
    ]
    blocking_canonical_mismatches = [
        item
        for item in canonical_mismatches
        if item.get("blocking_for_local_core") is True
    ]
    return {
        "source_count": len(normalized_sources),
        "mapping_count": len(mapping_rows),
        "approved_mapping_count": len(approved_rows),
        "approved_mapping_passed_count": len(approved_passed),
        "rejected_or_unapproved_mapping_count": len(rejected_rows),
        "missing_source_value_count": len(missing_values),
        "value_mismatch_count": len(value_mismatches),
        "identity_failure_count": len(identity_failures),
        "canonical_mismatch_count": len(canonical_mismatches),
        "blocking_canonical_mismatch_count": len(blocking_canonical_mismatches),
        "blocking_issue_count": (
            len(value_mismatches)
            + len(identity_failures)
            + len(blocking_canonical_mismatches)
        ),
    }


__all__ = [
    "CANONICAL_COMPARISON_BLOCKING_SOURCES",
    "CANONICAL_COMPARISON_TOLERANCE_OVERRIDES",
    "FINANCIAL_STATEMENT_AMOUNT_TYPES",
    "IDENTITY_SPECS",
    "MACHINE_REVIEW_APPROVED",
    "MACHINE_REVIEW_HUMAN",
    "MACHINE_REVIEW_MORE_EVIDENCE",
    "MACHINE_REVIEW_REJECTED",
    "MANUAL_REJECTION_KEYS",
    "MANUAL_RESOLUTIONS",
    "PER_SHARE_FIELD_HINTS",
    "REPORT_PERIOD_ALIASES",
    "STATEMENT_TYPE_BY_FAMILY",
    "audit_sina_ths_financial_mapping_sample",
    "parse_csv",
]
