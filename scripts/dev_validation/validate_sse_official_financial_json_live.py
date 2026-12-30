#!/usr/bin/env python
"""Thin CLI wrapper for ``research.financial_sse_official_validation``."""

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


from research.financial_cli_helpers import (  # noqa: E402,F401
    enable_official_source_config,
    json_ready,
    normalize_report_periods,
)
from research.financial_sse_official_validation import (  # noqa: E402,F401
    DEFAULT_REQUIRED_CORE_FACTS,
    _InstrumentListDbOps,
    _extract_core_fact_values,
    _instrument_from_id,
    _parse_instrument_ids,
    _parse_report_periods,
    _prepare_config,
    _validate_instrument_core_facts,
    run_validation,
)
from research.official_financial_source_profiles import (  # noqa: E402
    default_official_source_for_exchange,
)


def _default_db_path() -> Path:
    return (
        Path(tempfile.gettempdir())
        / f"quote_official_financial_json_live_{os.getpid()}.db"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate live official financial structured JSON ingestion.",
    )
    parser.add_argument("--instrument-id", default="600000.SH")
    parser.add_argument(
        "--instrument-ids",
        help="Comma-separated instrument ids. Overrides --instrument-id.",
    )
    parser.add_argument("--exchange", default="SSE")
    parser.add_argument(
        "--official-source",
        help="Official source to enable in memory. Defaults to sse for SSE, cninfo for SZSE/BSE.",
    )
    parser.add_argument("--report-period", default="2023Q4")
    parser.add_argument(
        "--report-periods",
        help="Comma-separated report periods. Overrides --report-period.",
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=_default_db_path(),
        help="Isolated SQLite DB path. Defaults to a temp path with the current pid.",
    )
    parser.add_argument(
        "--required-core-facts",
        help="Comma-separated core facts required for pass/fail.",
    )
    parser.add_argument(
        "--request-timeout-seconds",
        type=float,
        help="Override SSE official request timeout in the in-memory validation config.",
    )
    parser.add_argument(
        "--request-interval-seconds",
        type=float,
        help="Override SSE official request interval in the in-memory validation config.",
    )
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    required = (
        [part.strip() for part in args.required_core_facts.split(",") if part.strip()]
        if args.required_core_facts
        else None
    )
    result = asyncio.run(
        run_validation(
            instrument_ids=(
                _parse_instrument_ids(args.instrument_ids)
                if args.instrument_ids
                else [args.instrument_id]
            ),
            exchange=args.exchange,
            report_period=args.report_period if not args.report_periods else None,
            report_periods=(
                _parse_report_periods(args.report_periods)
                if args.report_periods
                else None
            ),
            db_path=args.db_path,
            official_source=args.official_source
            or default_official_source_for_exchange(args.exchange),
            required_core_facts=required,
            request_timeout_seconds=args.request_timeout_seconds,
            request_interval_seconds=args.request_interval_seconds,
        )
    )
    print(json.dumps(json_ready(result), ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
