"""Thin CLI adapter for exact daily quote gap detection and repair.

All detection, trading-calendar admission, skip-list management, and quote
persistence are owned by ``quote_maintenance.GapRepairService``.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from typing import Any, Dict, Optional

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("gap_repair")

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from quote_maintenance.gap_repair_service import GapRepairService


async def main(
    args: argparse.Namespace,
    *,
    service: Optional[GapRepairService] = None,
) -> Dict[str, Any]:
    """Run exact daily gap repair through the authoritative ``GapRepairService``."""
    owns_resources = service is None
    factory = None
    db_ops = None
    try:
        exchanges = [args.exchange.upper()] if args.exchange else None
        instrument_types = [args.type] if args.type else None
        if owns_resources:
            from database.__init__ import db_ops as _db_ops
            from database.connection import db_workload_context
            from data_sources.source_factory import DataSourceFactory

            db_ops = _db_ops
            async with db_workload_context("task"):
                await db_ops.initialize()
                factory = DataSourceFactory(db_ops)
                await factory.initialize()
                service = GapRepairService(db_ops=db_ops, source_factory=factory)
                report = await service.run_exact_gap_repair(
                    exchanges=exchanges,
                    instrument_types=instrument_types,
                    limit=args.limit,
                    dry_run=bool(args.dry_run),
                )
        else:
            report = await service.run_exact_gap_repair(
                exchanges=exchanges,
                instrument_types=instrument_types,
                limit=args.limit,
                dry_run=bool(args.dry_run),
            )
        summary = report.get("summary") or {}
        mode_label = "[DRY RUN] " if args.dry_run else ""
        print("\n" + "=" * 60)
        print(f"📊 {mode_label}精确缺口检测与修复报告")
        print("=" * 60)
        print(f"检测到缺口段数    : {summary.get('detected_gaps', 0)}")
        print(f"候选缺口段数      : {summary.get('candidate_gaps', 0)}")
        print(f"报告缺口段数      : {summary.get('reportable_gaps', 0)}")
        print(f"影响品种总数      : {summary.get('affected_stocks', 0)}")
        print("-" * 60)
        if not args.dry_run:
            print(f"✅ 成功修复段数    : {summary.get('repaired_gaps', 0)}")
            print(f"❌ 修复失败段数    : {summary.get('failed_repairs', 0)}")
            print(f"⏭️ 跳表跳过段数    : {summary.get('skipped_known_failures', 0)}")
        print("=" * 60)
        return report
    finally:
        if owns_resources:
            if factory is not None:
                await factory.close_all()
            db_mgr = getattr(db_ops, "db", None)
            if db_mgr is not None and callable(getattr(db_mgr, "close_async", None)):
                await db_mgr.close_async()


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments preserving all legacy operator flags."""
    parser = argparse.ArgumentParser(description="精确缺口检测与修复 - 对比交易日历逐日校验")
    parser.add_argument("--exchange", type=str, default=None, help="指定交易所（如 SSE、SZSE）")
    parser.add_argument("--type", type=str, default=None, help="品种类型（如 stock、index）")
    parser.add_argument("--limit", type=int, default=None, help="限制处理品种数量（调试用）")
    parser.add_argument("--dry-run", action="store_true", help="仅扫描并统计缺口，不进行修复")
    return parser.parse_args()


if __name__ == "__main__":
    asyncio.run(main(parse_args()))
