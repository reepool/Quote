#!/usr/bin/env python
"""Thin CLI wrapper for ``research.financial_sse_official_batches``."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


from research.financial_cli_helpers import json_ready, normalize_report_periods  # noqa: E402,F401
from research.financial_sse_official_batches import (  # noqa: E402,F401
    DEFAULT_SAMPLE_IDS_BY_EXCHANGE,
    _checkpoint_batch_record,
    _checkpoint_key,
    _checkpoint_metadata_matches,
    _completed_checkpoint_keys,
    _first_present,
    _load_checkpoint,
    _load_instrument_ids_from_quotes_db,
    _mark_checkpoint_failure,
    _mark_checkpoint_success,
    _merge_period_summaries,
    _normalize_report_periods,
    _period_summaries,
    _save_checkpoint,
    _sync_summary,
    chunked,
    parse_instrument_ids,
    parse_report_periods,
    resolve_instrument_ids,
    run_batches,
)
from research.financial_sse_official_validation import run_validation  # noqa: E402,F401
from research.official_financial_source_profiles import (  # noqa: E402
    default_official_source_for_exchange,
)


def _default_db_path() -> Path:
    return (
        Path(tempfile.gettempdir())
        / f"quote_official_financial_json_batches_{os.getpid()}.db"
    )


def _default_checkpoint_path() -> Path:
    return (
        Path(tempfile.gettempdir())
        / f"quote_official_financial_json_batches_{os.getpid()}.checkpoint.json"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate official financial structured JSON in batches.",
    )
    parser.add_argument("--exchange", default="SSE")
    parser.add_argument(
        "--official-source",
        help="Official source. Defaults to sse for SSE and cninfo for SZSE/BSE.",
    )
    parser.add_argument("--report-period", default="2023Q4")
    parser.add_argument(
        "--report-periods",
        help="Comma-separated report periods. Overrides --report-period.",
    )
    parser.add_argument("--instrument-ids")
    parser.add_argument(
        "--limit",
        type=int,
        default=5,
        help="Limit instruments loaded from quotes DB. Defaults to 5.",
    )
    parser.add_argument("--batch-size", type=int, default=5)
    parser.add_argument("--batch-timeout-seconds", type=float, default=60.0)
    parser.add_argument("--request-timeout-seconds", type=float, default=8.0)
    parser.add_argument("--request-interval-seconds", type=float, default=0.2)
    parser.add_argument(
        "--required-core-facts",
        help="Comma-separated production canonical core facts used for strict readiness.",
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=_default_db_path(),
        help="Isolated SQLite DB path. Defaults to temp dir with the current pid.",
    )
    parser.add_argument(
        "--checkpoint-path",
        type=Path,
        default=_default_checkpoint_path(),
        help="JSON checkpoint path. Existing completed instruments are skipped.",
    )
    parser.add_argument(
        "--include-batch-details",
        action="store_true",
        help="Include each nested validator result. Disabled by default for larger samples.",
    )
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    instrument_ids = resolve_instrument_ids(
        instrument_ids=parse_instrument_ids(args.instrument_ids),
        exchange=args.exchange,
        limit=args.limit,
    )
    result = asyncio.run(
        run_batches(
            instrument_ids=instrument_ids,
            exchange=args.exchange,
            official_source=args.official_source
            or default_official_source_for_exchange(args.exchange),
            report_periods=(
                parse_report_periods(args.report_periods)
                if args.report_periods
                else [args.report_period]
            ),
            db_path=args.db_path,
            batch_size=args.batch_size,
            batch_timeout_seconds=args.batch_timeout_seconds,
            request_timeout_seconds=args.request_timeout_seconds,
            request_interval_seconds=args.request_interval_seconds,
            checkpoint_path=args.checkpoint_path,
            include_batch_details=args.include_batch_details,
            required_core_facts=(
                [part.strip() for part in args.required_core_facts.split(",") if part.strip()]
                if args.required_core_facts
                else None
            ),
        )
    )
    print(json.dumps(json_ready(result), ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
