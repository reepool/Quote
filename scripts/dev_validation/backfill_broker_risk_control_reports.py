#!/usr/bin/env python
"""Thin CLI wrapper for ``research.broker_risk_control_backfill``."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from data_manager import data_manager
from research.broker_risk_control import (
    BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
)
from research.broker_risk_control_backfill import (  # noqa: F401
    _announcement_id,
    _announcement_time,
    _announcement_url,
    _broker_scope_eligible,
    _financial_storage_scope,
    _json_dict,
    _load_existing_net_capital_pairs,
    _parse_date,
    _quarter_end_period,
    _resolve_record_instrument_by_symbol,
    _select_broker_instruments_from_industry_memberships,
    build_candidate_report_periods,
    build_default_announcement_window,
    filter_standalone_supplement_records_for_primary_gaps,
    load_existing_broker_risk_control_records,
    load_shared_broker_annual_report_records,
    run_broker_risk_control_backfill,
    scan_broker_risk_control_announcements,
    select_broker_instruments,
)
from research.financial_cli_helpers import json_ready, parse_exchanges
from scripts.research_cli_support import initialize_manager_for_research_cli


async def _run(args: argparse.Namespace) -> Dict[str, Any]:
    if data_manager.research_storage is None:
        await initialize_manager_for_research_cli(data_manager)
    if data_manager.research_storage is None:
        raise RuntimeError("research storage is not initialized")
    exchanges = parse_exchanges(args.exchanges) or ["SSE", "SZSE", "BSE"]
    return run_broker_risk_control_backfill(
        db_ops=data_manager.db_ops,
        storage=data_manager.research_storage,
        exchanges=exchanges,
        as_of_date=args.as_of_date,
        quarters=args.quarters,
        start_date=args.start_date,
        end_date=args.end_date,
        limit_instruments=args.limit_instruments,
        instrument_ids=_parse_csv(args.instrument_ids),
        write=args.write,
        scan_only=args.scan_only,
        page_size=args.page_size,
        max_pages=args.max_pages,
        per_instrument_scan=not args.no_per_instrument_scan,
        per_instrument_page_size=args.per_instrument_page_size,
        per_instrument_max_pages=args.per_instrument_max_pages,
        report_period_types=_parse_csv(args.report_period_types),
        source_profile=args.source_profile,
        include_standalone_supplement=args.include_standalone_supplement,
        archive_root=args.archive_root,
        tier=args.tier,
        repair_existing=args.repair_existing,
        research_config=data_manager.research_config,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Backfill broker risk-control reports through the financial disclosure chain.",
    )
    parser.add_argument("--exchanges", default="SSE,SZSE,BSE")
    parser.add_argument("--as-of-date", default="")
    parser.add_argument("--quarters", type=int, default=12)
    parser.add_argument("--start-date", default="")
    parser.add_argument("--end-date", default="")
    parser.add_argument("--limit-instruments", type=int, default=5)
    parser.add_argument("--instrument-ids", default="")
    parser.add_argument("--page-size", type=int, default=30)
    parser.add_argument("--max-pages", type=int, default=20)
    parser.add_argument("--no-per-instrument-scan", action="store_true")
    parser.add_argument("--per-instrument-page-size", type=int, default=30)
    parser.add_argument("--per-instrument-max-pages", type=int, default=6)
    parser.add_argument("--report-period-types", default="annual,semiannual")
    parser.add_argument(
        "--source-profile", default=BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE
    )
    parser.add_argument("--include-standalone-supplement", action="store_true")
    parser.add_argument(
        "--archive-root",
        default="data/filings/financial_statements/broker_risk_control",
    )
    parser.add_argument("--tier", default="history", choices=["hot", "history"])
    parser.add_argument("--scan-only", action="store_true")
    parser.add_argument(
        "--repair-existing",
        action="store_true",
        help="Reparse existing archived manifests and replace facts instead of scanning CNInfo.",
    )
    parser.add_argument(
        "--write",
        action="store_true",
        help="Persist manifests, archived PDFs, and numeric facts.",
    )
    parser.add_argument("--output", default="")
    return parser


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = build_parser().parse_args()
    result = asyncio.run(_run(args))
    payload = json.dumps(
        json_ready(result), ensure_ascii=False, indent=2, sort_keys=True
    )
    if args.output:
        Path(args.output).write_text(payload, encoding="utf-8")
    print(payload)
    return 0 if result.get("status") in {"success", "partial", "scan_only"} else 1


def _parse_csv(raw: Optional[str]) -> Optional[List[str]]:
    if not raw:
        return None
    values = [item.strip() for item in raw.split(",") if item.strip()]
    return values or None


if __name__ == "__main__":
    raise SystemExit(main())
