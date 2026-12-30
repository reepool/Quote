#!/usr/bin/env python
"""Thin CLI wrapper for ``research.financial_l1_full_import``."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import List, Optional


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


from research.financial_cli_helpers import json_ready, parse_exchanges  # noqa: E402
from research.financial_coverage_audit import DEFAULT_REQUIRED_CANONICAL_FACTS  # noqa: E402,F401
from research.financial_l1_full_import import (  # noqa: E402,F401
    COMPLETED_BATCH_STATUSES,
    DEFAULT_ACCEPTED_SOURCE_GAPS,
    DEFAULT_ACCEPTED_SOURCE_GAP_EXCHANGES,
    DEFAULT_CLI_LOG_ROOT,
    DEFAULT_SCHEDULER_LOG_ROOT,
    _batch_index_set,
    _drop_review_batch,
    _review_batch_indexes,
    accepted_source_gaps_from_manifest_lifecycle,
    append_progress_line,
    apply_batch_status_to_progress,
    build_or_load_manifest,
    find_resumable_full_import_log_dir,
    full_import_run_is_resumable,
    load_progress,
    merge_accepted_source_gaps,
    parse_csv,
    progress_path,
    read_json,
    resolve_full_import_log_dir,
    resolve_report_periods,
    run_full_import,
    save_progress,
    selected_batches,
    setup_logging,
    split_ready_existing_targets,
    target_has_required_facts,
    write_json,
)
from research.financial_local_core_dryrun import (  # noqa: E402,F401
    DEFAULT_SOURCE_ORDER,
    dryrun_console_summary,
    parse_accepted_source_gaps,
    parse_dryrun_targets,
    run_local_core_dryrun,
)
from research.financial_local_core_manifest import (  # noqa: E402,F401
    DEFAULT_EXCHANGES,
    build_local_core_import_manifest,
    collect_target_instruments,
    load_financial_disclosure_events,
    manifest_console_summary,
    parse_report_periods,
    parse_required_canonical_facts,
    write_batch_target_files,
    write_target_file,
)
from research.financial_source_field_mapping import MAPPING_VERSION  # noqa: E402
from scripts.research_cli_support import initialize_manager_for_research_cli  # noqa: E402,F401


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run resumable Sina/THS L1 financial full import into financials.db."
    )
    parser.add_argument(
        "--report-periods",
        help=(
            "Explicit comma-separated report periods. If omitted, the script uses "
            "--period-window latest."
        ),
    )
    parser.add_argument(
        "--period-window",
        choices=["latest", "explicit"],
        default="latest",
        help="Use latest rolling quarters when --report-periods is omitted.",
    )
    parser.add_argument(
        "--rolling-quarters",
        type=int,
        default=10,
        help="Number of latest disclosed quarters to import for --period-window latest.",
    )
    parser.add_argument(
        "--baseline-report-period",
        default="2024Q1",
        help="Earliest configured report period before rolling back to satisfy window size.",
    )
    parser.add_argument(
        "--latest-report-period",
        help="Optional disclosed-period override, e.g. 2026Q1 or 2026-03-31.",
    )
    parser.add_argument(
        "--optional-anchor-period",
        help="Optional anchor period, e.g. 2023Q4, included only with --include-optional-anchor.",
    )
    parser.add_argument("--include-optional-anchor", action="store_true")
    parser.add_argument("--db-path", type=Path, default=Path("data/financials.db"))
    parser.add_argument("--log-dir", type=Path, default=None)
    parser.add_argument("--exchanges", default=",".join(DEFAULT_EXCHANGES))
    parser.add_argument("--limit-per-exchange", type=int)
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--mapping-version", default=MAPPING_VERSION)
    parser.add_argument("--source-order", default=",".join(DEFAULT_SOURCE_ORDER))
    parser.add_argument(
        "--required-canonical-facts",
        default=",".join(DEFAULT_REQUIRED_CANONICAL_FACTS),
    )
    parser.add_argument("--request-interval-seconds", type=float, default=0.2)
    parser.add_argument("--request-timeout-seconds", type=float, default=20.0)
    parser.add_argument("--accepted-source-gap", action="append", default=[])
    parser.add_argument(
        "--accepted-source-gap-exchanges",
        default=",".join(DEFAULT_ACCEPTED_SOURCE_GAP_EXCHANGES),
        help=(
            "Comma-separated exchanges whose required-fact gaps are recorded but "
            "do not block full import. Default: BSE."
        ),
    )
    parser.add_argument(
        "--stop-on-needs-review",
        action="store_true",
        help="Stop at the first batch with blocking readback gaps instead of recording and continuing.",
    )
    parser.add_argument(
        "--no-skip-ready-targets",
        action="store_true",
        help="Disable local DB readiness checks that skip targets already imported for all requested periods.",
    )
    parser.add_argument(
        "--no-default-accepted-source-gaps",
        action="store_true",
        help="Do not include the currently reviewed BSE/pre-listing STAR accepted gaps.",
    )
    parser.add_argument(
        "--financial-disclosure-events-path",
        type=Path,
        help=(
            "Optional JSON event file generated from CNInfo announcement scans. "
            "periodic_report_delayed_or_suspended events are merged into manifest "
            "accepted gaps."
        ),
    )
    parser.add_argument(
        "--skip-instrument-master-governance",
        action="store_true",
        help="Skip the shared A-share instrument-master freshness check before manifest build.",
    )
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--manifest-only", action="store_true")
    parser.add_argument("--start-batch", type=int)
    parser.add_argument("--end-batch", type=int)
    parser.add_argument("--max-batches", type=int)
    return parser


async def async_main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    accepted_gaps = list(args.accepted_source_gap or [])
    if not args.no_default_accepted_source_gaps:
        accepted_gaps = list(DEFAULT_ACCEPTED_SOURCE_GAPS) + accepted_gaps
    report_periods = resolve_report_periods(
        report_periods=args.report_periods,
        period_window=args.period_window,
        rolling_quarters=args.rolling_quarters,
        baseline_report_period=args.baseline_report_period,
        latest_report_period=args.latest_report_period,
        optional_anchor_period=args.optional_anchor_period,
        include_optional_anchor=args.include_optional_anchor,
    )
    summary = await run_full_import(
        log_dir=resolve_full_import_log_dir(
            args.log_dir,
            resume=args.resume,
            root=DEFAULT_CLI_LOG_ROOT,
        ),
        db_path=args.db_path,
        report_periods=report_periods,
        exchanges=parse_exchanges(args.exchanges) or list(DEFAULT_EXCHANGES),
        limit_per_exchange=args.limit_per_exchange,
        batch_size=args.batch_size,
        mapping_version=args.mapping_version,
        source_order=parse_csv(args.source_order) or list(DEFAULT_SOURCE_ORDER),
        required_canonical_facts=parse_required_canonical_facts(
            args.required_canonical_facts
        ),
        financial_disclosure_events=load_financial_disclosure_events(
            args.financial_disclosure_events_path
        ),
        accepted_source_gap_specs=accepted_gaps,
        accepted_source_gap_exchanges=parse_csv(args.accepted_source_gap_exchanges),
        continue_on_needs_review=not args.stop_on_needs_review,
        skip_ready_targets=not args.no_skip_ready_targets,
        request_interval_seconds=args.request_interval_seconds,
        request_timeout_seconds=args.request_timeout_seconds,
        instrument_master_governance_enabled=not args.skip_instrument_master_governance,
        resume=args.resume,
        manifest_only=args.manifest_only,
        start_batch=args.start_batch,
        end_batch=args.end_batch,
        max_batches=args.max_batches,
    )
    print(json.dumps(json_ready(summary), ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if summary.get("status") in {"success", "success_with_review", "manifest_ready"} else 2


def main(argv: Optional[List[str]] = None) -> int:
    return asyncio.run(async_main(argv))


if __name__ == "__main__":
    raise SystemExit(main())
