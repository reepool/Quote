#!/usr/bin/env python
"""Thin CLI wrapper for ``research.financial_coverage_audit``."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


from research.financial_cli_helpers import json_ready, normalize_report_periods  # noqa: E402,F401
from research.financial_coverage_audit import (  # noqa: E402,F401
    ALIAS_HINTS_BY_REQUIRED,
    DEFAULT_REQUIRED_CANONICAL_FACTS,
    DERIVATION_COMPONENTS_BY_REQUIRED,
    SEMANTIC_SUBSTITUTES_BY_REQUIRED,
    _alias_gap_candidates,
    _audit_instrument_period,
    _canonical_unit_conflicts,
    _classify_gap_reasons,
    _count_gap_reasons,
    _count_values,
    _derivation_component_gaps,
    _load_core_fact_warnings,
    _load_numeric_rows,
    _loads_json,
    _normalize_alias_hint,
    _semantic_warning_matches_required,
    audit_financial_numeric_fact_coverage,
    parse_csv,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Audit stored financial numeric fact field coverage.",
    )
    parser.add_argument("--db-path", type=Path, required=True)
    parser.add_argument("--instrument-ids", required=True)
    parser.add_argument("--report-periods", required=True)
    parser.add_argument(
        "--required-canonical-facts",
        help="Comma-separated canonical facts required for the audit.",
    )
    parser.add_argument("--include-history", action="store_true")
    parser.add_argument("--output-path", type=Path)
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    result = audit_financial_numeric_fact_coverage(
        db_path=args.db_path,
        instrument_ids=parse_csv(args.instrument_ids),
        report_periods=parse_csv(args.report_periods),
        required_canonical_facts=parse_csv(args.required_canonical_facts) or None,
        include_history=args.include_history,
    )
    payload = json_ready(result)
    if args.output_path:
        args.output_path.parent.mkdir(parents=True, exist_ok=True)
        with args.output_path.open("w", encoding="utf-8") as file_obj:
            json.dump(payload, file_obj, ensure_ascii=False, indent=2, sort_keys=True)
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
