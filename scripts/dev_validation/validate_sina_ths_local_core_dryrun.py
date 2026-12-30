#!/usr/bin/env python
"""Thin CLI wrapper for ``research.financial_local_core_dryrun``."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from pathlib import Path
from typing import List, Optional


ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


from research.financial_cli_helpers import json_ready  # noqa: E402
from research.financial_coverage_audit import DEFAULT_REQUIRED_CANONICAL_FACTS  # noqa: E402
from research.financial_local_core_audit import (  # noqa: E402,F401
    LiveAuditTarget,
    parse_csv,
    parse_targets,
)
from research.financial_local_core_dryrun import (  # noqa: E402,F401
    DEFAULT_ACCEPTED_SOURCE_GAP_CLASSIFICATION,
    DEFAULT_EXCHANGE_ACCEPTED_SOURCE_GAP_CLASSIFICATION,
    DEFAULT_SOURCE_ORDER,
    DEFAULT_TARGETS,
    AcceptedSourceGaps,
    StaticInstrumentDbOps,
    _industry_code_for_profile,
    _industry_names_for_profile,
    _mapping_catalog_counts,
    _profile_resolutions_from_sync,
    _read_local_core_results,
    _source_manifest_counts,
    build_local_core_research_config,
    default_db_path,
    dryrun_console_summary,
    industry_snapshot_for_target,
    parse_accepted_source_gaps,
    parse_dryrun_targets,
    read_target_file,
    run_local_core_dryrun,
    seed_profile_memberships,
    split_not_ready_reads,
    summarize_not_ready_reads,
)
from research.financial_source_field_mapping import MAPPING_VERSION  # noqa: E402


LOGGER = logging.getLogger(__name__)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run an isolated SQLite dry run for Sina/THS L1 local-core facts."
    )
    parser.add_argument(
        "--target",
        action="append",
        help=(
            "Dry-run target as instrument_id:exchange:profile. "
            "Can be provided multiple times."
        ),
    )
    parser.add_argument(
        "--target-file",
        action="append",
        type=Path,
        help=(
            "Newline-delimited target file using instrument_id:exchange:profile. "
            "Can be provided multiple times and combined with --target."
        ),
    )
    parser.add_argument(
        "--report-periods",
        required=True,
        help="Comma-separated report periods, e.g. 2024-12-31,2024-09-30",
    )
    parser.add_argument("--db-path", help="Temporary SQLite db path. Defaults to temp dir.")
    parser.add_argument("--output-path", help="Evidence JSON output path.")
    parser.add_argument("--mapping-version", default=MAPPING_VERSION)
    parser.add_argument(
        "--source-order",
        default=",".join(DEFAULT_SOURCE_ORDER),
        help="Comma-separated AkShare statement interfaces used by local_core.",
    )
    parser.add_argument(
        "--required-canonical-facts",
        default=",".join(DEFAULT_REQUIRED_CANONICAL_FACTS),
    )
    parser.add_argument("--request-interval-seconds", type=float, default=0.2)
    parser.add_argument("--request-timeout-seconds", type=float, default=20.0)
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Print a compact summary instead of the full evidence JSON.",
    )
    parser.add_argument(
        "--accepted-source-gap",
        action="append",
        help=(
            "Source-confirmed missing facts to treat as accepted gaps, using "
            "instrument_id:report_period:fact[,fact][:classification]. "
            "Can be repeated. Example classification: "
            "pre_listing_incomplete_structured_statement."
        ),
    )
    parser.add_argument(
        "--accepted-source-gap-exchange",
        action="append",
        default=[],
        help=(
            "Treat required-fact gaps for an exchange as accepted source gaps. "
            "Use for explicitly optional exchanges such as BSE during full import."
        ),
    )
    return parser


async def async_main(argv: Optional[List[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    file_targets = []
    for target_file in args.target_file or []:
        file_targets.extend(read_target_file(target_file))
    raw_targets = file_targets + (args.target or [])
    if not raw_targets:
        raw_targets = list(DEFAULT_TARGETS)
    targets = parse_dryrun_targets(raw_targets)
    result = await run_local_core_dryrun(
        targets=targets,
        report_periods=parse_csv(args.report_periods),
        db_path=Path(args.db_path) if args.db_path else default_db_path(),
        mapping_version=args.mapping_version,
        source_order=parse_csv(args.source_order, default=DEFAULT_SOURCE_ORDER),
        required_canonical_facts=parse_csv(args.required_canonical_facts),
        request_interval_seconds=args.request_interval_seconds,
        request_timeout_seconds=args.request_timeout_seconds,
        accepted_source_gaps=parse_accepted_source_gaps(args.accepted_source_gap),
        accepted_source_gap_exchanges=args.accepted_source_gap_exchange,
    )
    payload = json.dumps(json_ready(result), ensure_ascii=False, indent=2, sort_keys=True)
    if args.output_path:
        Path(args.output_path).write_text(payload + "\n", encoding="utf-8")
        LOGGER.info("[L1LocalCoreDryRun] evidence written path=%s", args.output_path)
    if args.quiet:
        print(
            json.dumps(
                json_ready(dryrun_console_summary(result)),
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            )
        )
    else:
        print(payload)
    return (
        0
        if result["status"] in {"success", "success_with_accepted_source_gaps"}
        else 2
    )


def main(argv: Optional[List[str]] = None) -> int:
    return asyncio.run(async_main(argv))


if __name__ == "__main__":
    raise SystemExit(main())
