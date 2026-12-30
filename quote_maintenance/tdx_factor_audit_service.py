"""Authoritative application service for TDX self-computed factor audits."""

from __future__ import annotations

import logging
from typing import Any, Callable, Dict, Optional

from utils.date_utils import get_shanghai_time
from utils.sync_contracts import ExecutionResult, SyncMode

from .models import TdxFactorAuditCommand

audit_logger = logging.getLogger("quote_maintenance.tdx_factor_audit")

ALLOWED_EXCHANGES = frozenset({"SSE", "SZSE", "BSE"})
ALLOWED_MODES = frozenset({"full", "resume"})


def _default_audit_manager_factory() -> Any:
    """Lazily resolve ``FactorAuditManager`` to avoid module-level cycles."""
    from utils.factor_audit_manager import FactorAuditManager

    return FactorAuditManager()


class TdxFactorAuditService:
    """Unified execution wrapper for TDX adjustment-factor cross-validation audits."""

    def __init__(
        self,
        audit_manager_factory: Optional[Callable[[], Any]] = None,
    ) -> None:
        self._audit_manager_factory = (
            audit_manager_factory or _default_audit_manager_factory
        )

    @staticmethod
    def validate_command(command: TdxFactorAuditCommand) -> TdxFactorAuditCommand:
        """Validate and normalize audit command parameters."""
        exchange = str(command.exchange or "").strip().upper()
        if exchange not in ALLOWED_EXCHANGES:
            raise ValueError(
                f"Unsupported exchange {command.exchange!r}; "
                f"expected one of {sorted(ALLOWED_EXCHANGES)}"
            )
        mode = str(command.mode or "resume").strip().lower()
        if mode not in ALLOWED_MODES:
            raise ValueError(
                f"Unsupported audit mode {command.mode!r}; "
                f"expected one of {sorted(ALLOWED_MODES)}"
            )
        limit = int(command.limit or 0)
        if limit < 0:
            raise ValueError(f"Audit limit must be >= 0, got {limit}")
        return TdxFactorAuditCommand(exchange=exchange, mode=mode, limit=limit)

    async def run_audit(
        self,
        exchange: str,
        mode: str = "resume",
        limit: int = 0,
    ) -> Dict[str, Any]:
        """Run a TDX factor audit and return a structured ``ExecutionResult``."""
        return await self.execute(
            TdxFactorAuditCommand(exchange=exchange, mode=mode, limit=limit)
        )

    async def execute(self, command: TdxFactorAuditCommand) -> Dict[str, Any]:
        """Execute a validated ``TdxFactorAuditCommand``."""
        normalized = self.validate_command(command)
        started_at = get_shanghai_time()
        try:
            manager = self._audit_manager_factory()
            report_path = await manager.run_audit(
                exchange=normalized.exchange,
                mode=normalized.mode,
                limit=normalized.limit,
            )
            finished_at = get_shanghai_time()
            exec_result = ExecutionResult(
                job_name="tdx_factor_audit",
                mode=SyncMode.AUDIT,
                status="success",
                counts={"reports_generated": 1 if report_path else 0},
                started_at=started_at.isoformat(),
                finished_at=finished_at.isoformat(),
                elapsed_sec=round((finished_at - started_at).total_seconds(), 3),
                metadata={
                    "exchange": normalized.exchange,
                    "audit_mode": normalized.mode,
                    "limit": normalized.limit,
                    "report_path": report_path,
                },
            )
            return {
                "status": "success",
                "exchange": normalized.exchange,
                "mode": normalized.mode,
                "limit": normalized.limit,
                "report_path": report_path,
                "execution_result": exec_result.to_dict(),
            }
        except Exception as exc:
            finished_at = get_shanghai_time()
            audit_logger.error(
                "[TdxFactorAuditService] Audit failed for %s (mode=%s): %s",
                normalized.exchange,
                normalized.mode,
                exc,
            )
            exec_result = ExecutionResult(
                job_name="tdx_factor_audit",
                mode=SyncMode.AUDIT,
                status="failed",
                counts={"reports_generated": 0},
                errors=[str(exc)],
                started_at=started_at.isoformat(),
                finished_at=finished_at.isoformat(),
                elapsed_sec=round((finished_at - started_at).total_seconds(), 3),
                metadata={
                    "exchange": normalized.exchange,
                    "audit_mode": normalized.mode,
                    "limit": normalized.limit,
                },
            )
            return {
                "status": "failed",
                "exchange": normalized.exchange,
                "mode": normalized.mode,
                "limit": normalized.limit,
                "report_path": None,
                "error": str(exc),
                "execution_result": exec_result.to_dict(),
            }


__all__ = ["TdxFactorAuditService"]
