#!/usr/bin/env python
"""Thin CLI wrapper for ``research.financial_local_core_audit``."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import List, Optional


ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


from research.financial_cli_helpers import json_ready  # noqa: E402
from research.financial_coverage_audit import DEFAULT_REQUIRED_CANONICAL_FACTS  # noqa: E402
from research.financial_local_core_audit import (  # noqa: E402,F401
    DEFAULT_SOURCES,
    TARGET_PRESETS,
    FinancialLiveSourceFetcher,
    LiveAuditTarget,
    _accumulate_sample_summary,
    _build_promotion_blockers,
    _count_payload_fields,
    _dataframe_records,
    _load_numeric_facts,
    _safe_average,
    _source_field_candidates_for_missing_core,
    _source_field_key,
    _summarize_live_audit,
    _summarize_period_field_variations,
    _validate_profile,
    parse_csv,
    parse_targets,
    resolve_target_inputs,
    resolve_target_profile,
    run_live_audit,
)
from research.financial_source_field_mapping import MAPPING_VERSION  # noqa: E402


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run bounded live audit evidence for Sina/THS local-core financial mappings."
    )
    parser.add_argument(
        "--target",
        action="append",
        help="Audit target as instrument_id:exchange:profile, e.g. 600000.SH:SSE:bank",
    )
    parser.add_argument(
        "--target-preset",
        action="append",
        choices=sorted(TARGET_PRESETS),
        help="Reusable target coverage set. Can be combined with explicit --target values.",
    )
    parser.add_argument("--report-periods", required=True, help="Comma-separated report periods")
    parser.add_argument(
        "--sources",
        default=",".join(DEFAULT_SOURCES),
        help="Comma-separated sources: sina_report,ths_report,cninfo_data20,eastmoney_report",
    )
    parser.add_argument("--output-path", help="Evidence JSON output path")
    parser.add_argument("--output-dir", help="Directory for temporary source evidence")
    parser.add_argument("--mode", default="direct", choices=["direct", "proxy_patch"])
    parser.add_argument("--request-interval-seconds", type=float, default=0.2)
    parser.add_argument("--batch-timeout-seconds", type=float, default=60.0)
    parser.add_argument("--request-timeout-seconds", type=float)
    parser.add_argument("--absolute-tolerance", type=float, default=1.0)
    parser.add_argument("--relative-tolerance", type=float, default=1e-6)
    parser.add_argument("--mapping-version", default=MAPPING_VERSION)
    parser.add_argument(
        "--required-canonical-facts",
        default=",".join(DEFAULT_REQUIRED_CANONICAL_FACTS),
        help=(
            "Comma-separated canonical facts required for promotion gates. "
            "Approved optional mappings are audited when present but are not "
            "treated as mandatory for every issuer."
        ),
    )
    return parser


async def async_main(argv: Optional[List[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    raw_targets = resolve_target_inputs(
        raw_targets=args.target,
        target_presets=args.target_preset,
    )
    storage = None
    if any(
        len([part for part in str(target).split(":") if part.strip()]) == 2
        for target in raw_targets
    ):
        from research.storage import ResearchStorageManager

        storage = ResearchStorageManager()
    fetcher = FinancialLiveSourceFetcher(
        mode=args.mode,
        request_interval_seconds=args.request_interval_seconds,
        batch_timeout_seconds=args.batch_timeout_seconds,
        request_timeout_seconds=args.request_timeout_seconds,
    )
    result = await run_live_audit(
        targets=parse_targets(raw_targets, storage=storage),
        report_periods=parse_csv(args.report_periods),
        sources=parse_csv(args.sources, default=DEFAULT_SOURCES),
        output_dir=Path(args.output_dir) if args.output_dir else None,
        absolute_tolerance=args.absolute_tolerance,
        relative_tolerance=args.relative_tolerance,
        mapping_version=args.mapping_version,
        required_canonical_facts=parse_csv(args.required_canonical_facts),
        fetcher=fetcher,
    )
    payload = json.dumps(json_ready(result), ensure_ascii=False, indent=2, sort_keys=True)
    if args.output_path:
        Path(args.output_path).write_text(payload + "\n", encoding="utf-8")
    else:
        print(payload)
    return 0 if result["status"] == "passed" else 2


def main(argv: Optional[List[str]] = None) -> int:
    return asyncio.run(async_main(argv))


if __name__ == "__main__":
    raise SystemExit(main())
