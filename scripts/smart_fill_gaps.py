"""Thin CLI adapter for chunked-range gap repair.

All SQL ``LEAD()`` scanning, trading-calendar write gating, quote persistence,
and factor sync are owned by ``quote_maintenance.GapRepairService``.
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
logger = logging.getLogger("smart_fill")

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from quote_maintenance.gap_repair_service import GapRepairService


async def main(
    args: argparse.Namespace,
    *,
    service: Optional[GapRepairService] = None,
) -> Dict[str, Any]:
    """Run chunked-range gap repair through the authoritative ``GapRepairService``."""
    owns_resources = service is None
    factory = None
    db_ops = None
    try:
        exchange = args.exchange.upper() if args.exchange else None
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
                stats = await service.run_smart_fill_gaps(
                    min_gap_days=int(args.min_gap_days),
                    exchange=exchange,
                    batch_size=int(args.batch_size),
                    dry_run=bool(args.dry_run),
                )
        else:
            stats = await service.run_smart_fill_gaps(
                min_gap_days=int(args.min_gap_days),
                exchange=exchange,
                batch_size=int(args.batch_size),
                dry_run=bool(args.dry_run),
            )
        print("\n" + "=" * 60)
        print("📊 智能缺口补足报告")
        print("=" * 60)
        print(f"检测到的缺口总数  : {stats.get('total_gaps', 0)}")
        print("-" * 60)
        print(f"✅ 成功补足        : {stats.get('filled', 0)} 段")
        print(f"⏭️  跳过(无数据)    : {stats.get('skipped', 0)} 段")
        print(f"❌ 失败             : {stats.get('failed', 0)} 段")
        print(f"📝 写入记录总数    : {stats.get('total_records', 0)} 条")
        print("=" * 60)
        return stats
    finally:
        if owns_resources:
            if factory is not None:
                await factory.close_all()
            db_mgr = getattr(db_ops, "db", None)
            if db_mgr is not None and callable(getattr(db_mgr, "close_async", None)):
                await db_mgr.close_async()


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments preserving all legacy operator flags."""
    parser = argparse.ArgumentParser(description="智能缺口补足 - 大段缺口快速修复")
    parser.add_argument(
        "--min-gap-days", type=int, default=15,
        help="最小缺口天数阈值（默认15，过滤春节/国庆等长假）",
    )
    parser.add_argument(
        "--exchange", type=str, default=None,
        help="指定交易所（如 SSE、SZSE），不指定则扫描全部",
    )
    parser.add_argument(
        "--batch-size", type=int, default=50,
        help="每批处理数量（默认50）",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="仅扫描并显示缺口，不进行下载",
    )
    return parser.parse_args()


if __name__ == "__main__":
    asyncio.run(main(parse_args()))
