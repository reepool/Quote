#!/usr/bin/env python
"""Thin CLI wrapper for ``research.financial_local_core_manifest``."""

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


from research.financial_cli_helpers import json_ready, parse_exchanges  # noqa: E402
from research.financial_coverage_audit import DEFAULT_REQUIRED_CANONICAL_FACTS  # noqa: E402,F401
from research.financial_local_core_manifest import (  # noqa: E402,F401
    DEFAULT_EXCHANGES,
    _storage_lookup,
    build_batches,
    build_local_core_import_manifest,
    classify_report_period_lifecycle,
    collect_target_instruments,
    disclosure_deadline_for_report_period,
    latest_quarter_end_before,
    load_financial_disclosure_events,
    manifest_console_summary,
    manifest_status,
    mapping_readiness_by_profile,
    parse_optional_date,
    parse_report_period_date,
    parse_report_periods,
    parse_required_canonical_facts,
    profile_resolution_risks,
    resolve_profile_for_instrument,
    summarize_report_period_lifecycle,
    write_batch_target_files,
    write_target_file,
)
from research.financial_source_field_mapping import MAPPING_VERSION  # noqa: E402
from scripts.research_cli_support import initialize_manager_for_research_cli  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Prepare a Sina/THS L1 local-core full-import manifest."
    )
    parser.add_argument("--exchanges", default=",".join(DEFAULT_EXCHANGES))
    parser.add_argument("--report-periods", required=True)
    parser.add_argument("--limit-per-exchange", type=int)
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--mapping-version", default=MAPPING_VERSION)
    parser.add_argument("--required-canonical-facts")
    parser.add_argument("--output-path", type=Path)
    parser.add_argument("--target-output-path", type=Path)
    parser.add_argument(
        "--batch-target-dir",
        type=Path,
        help="Optional directory to write one target file per manifest batch.",
    )
    parser.add_argument(
        "--financial-disclosure-events-path",
        type=Path,
        help=(
            "Optional JSON event file from CNInfo announcement scans. Events with "
            "classification=periodic_report_delayed_or_suspended are converted "
            "to manifest exclusions."
        ),
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Print a compact summary instead of the full manifest JSON.",
    )
    return parser


async def async_main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    from data_manager import data_manager

    await initialize_manager_for_research_cli(data_manager)
    try:
        instruments_by_exchange = await collect_target_instruments(
            data_manager.db_ops,
            exchanges=parse_exchanges(args.exchanges) or list(DEFAULT_EXCHANGES),
            limit_per_exchange=args.limit_per_exchange,
        )
        manifest = build_local_core_import_manifest(
            instruments_by_exchange=instruments_by_exchange,
            storage=data_manager.research_storage,
            report_periods=parse_report_periods(args.report_periods),
            mapping_version=args.mapping_version,
            required_canonical_facts=parse_required_canonical_facts(
                args.required_canonical_facts
            ),
            batch_size=args.batch_size,
            financial_disclosure_events=load_financial_disclosure_events(
                args.financial_disclosure_events_path
            ),
        )
    finally:
        close = getattr(data_manager, "close", None)
        if close is not None:
            await close()

    payload = json.dumps(json_ready(manifest), ensure_ascii=False, indent=2, sort_keys=True)
    if args.output_path:
        args.output_path.parent.mkdir(parents=True, exist_ok=True)
        args.output_path.write_text(payload + "\n", encoding="utf-8")
    if args.target_output_path:
        write_target_file(args.target_output_path, manifest["target_lines"])
    if args.batch_target_dir:
        manifest["batch_target_files"] = write_batch_target_files(
            args.batch_target_dir,
            manifest["batches"],
        )
    if args.quiet:
        print(
            json.dumps(
                json_ready(
                    manifest_console_summary(
                        manifest,
                        output_path=args.output_path,
                        target_output_path=args.target_output_path,
                        batch_target_dir=args.batch_target_dir,
                    )
                ),
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            )
        )
    else:
        print(payload)
    return 0 if manifest["status"] in {"ready", "needs_review"} else 2


def main(argv: Optional[List[str]] = None) -> int:
    return asyncio.run(async_main(argv))


if __name__ == "__main__":
    raise SystemExit(main())
