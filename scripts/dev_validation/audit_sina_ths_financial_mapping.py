#!/usr/bin/env python
"""Thin CLI wrapper for ``research.financial_sina_ths_mapping_audit``."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional


ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


from research.financial_cli_helpers import json_ready  # noqa: E402
from research.financial_sina_ths_mapping_audit import (  # noqa: E402,F401
    audit_sina_ths_financial_mapping_sample,
    parse_csv,
)
from research.financial_sina_ths_mapping_rules import (  # noqa: E402,F401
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
)
from research.financial_source_field_mapping import MAPPING_VERSION  # noqa: E402


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Audit a bounded Sina/THS financial field mapping sample."
    )
    parser.add_argument("--sample-path", required=True, help="Path to sample JSON")
    parser.add_argument("--output-path", help="Optional JSON output path")
    parser.add_argument("--profile", default="nonbank", choices=["nonbank", "bank"])
    parser.add_argument("--report-period", help="Override report period")
    parser.add_argument("--absolute-tolerance", type=float, default=1.0)
    parser.add_argument("--relative-tolerance", type=float, default=1e-6)
    parser.add_argument("--mapping-version", default=MAPPING_VERSION)
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    sample_path = Path(args.sample_path)
    with sample_path.open("r", encoding="utf-8") as handle:
        sample = json.load(handle)
    result = audit_sina_ths_financial_mapping_sample(
        sample,
        profile=args.profile,
        report_period=args.report_period,
        absolute_tolerance=args.absolute_tolerance,
        relative_tolerance=args.relative_tolerance,
        mapping_version=args.mapping_version,
    )
    payload = json.dumps(json_ready(result), ensure_ascii=False, indent=2, sort_keys=True)
    if args.output_path:
        Path(args.output_path).write_text(payload + "\n", encoding="utf-8")
    else:
        print(payload)
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
