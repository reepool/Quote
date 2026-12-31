#!/usr/bin/env python3
"""Thin CLI adapter for TDX self-computed adjustment-factor audits.

All validation and execution are owned by
``quote_maintenance.TdxFactorAuditService``.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from typing import Any, Dict, Optional

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from quote_maintenance.tdx_factor_audit_service import TdxFactorAuditService


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    """Parse CLI arguments preserving all legacy operator flags."""
    parser = argparse.ArgumentParser(description="自研复权因子审计工具")
    parser.add_argument(
        "--exchange",
        type=str,
        required=True,
        choices=["SSE", "SZSE", "BSE"],
        help="目标交易所 (SSE, SZSE, BSE)",
    )
    parser.add_argument(
        "--mode",
        type=str,
        default="resume",
        choices=["full", "resume"],
        help="运行模式: full (全量删后再算) 或 resume (断点续传/仅算缺失)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="限制验证数量 (调试用)",
    )
    return parser.parse_args(argv)


async def main(
    args: Optional[argparse.Namespace] = None,
    *,
    service: Optional[TdxFactorAuditService] = None,
) -> Dict[str, Any]:
    """Run a TDX factor audit via ``TdxFactorAuditService``."""
    parsed = args if args is not None else parse_args()
    owns_dm = service is None
    if service is None:
        from data_manager import data_manager
        from utils.logging_manager import initialize_logging

        initialize_logging(True)
        logging.getLogger().setLevel(logging.INFO)
        await data_manager.initialize()
        service = data_manager.tdx_factor_audit_service

    try:
        result = await service.run_audit(
            exchange=parsed.exchange,
            mode=parsed.mode,
            limit=parsed.limit,
        )
        if result.get("status") == "success":
            print(f"\n[Done] 审计完成。详细报告已生成至:\n{result.get('report_path')}")
        else:
            print(f"Error during auditing: {result.get('error')}")
        return result
    finally:
        if owns_dm:
            from data_manager import data_manager

            await data_manager.close()


if __name__ == "__main__":
    asyncio.run(main())
