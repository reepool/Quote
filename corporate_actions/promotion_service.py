"""Canonical adjustment-factor promotion, storage maintenance, and merge service.

Migrates verbatim from ``data_manager.py``:
- ``promote_a_share_canonical_adjustment_factor_candidate`` (L18434-18454)
- ``maintain_a_share_canonical_adjustment_factor_storage`` (L18456-18539)
- ``_promote_a_share_canonical_adjustment_factor_candidate`` (L18541-18743)
- ``_merge_promoted_canonical_target`` (L22659-22692)

Preserves 100% business semantics, mutation lock serialization, preflight &
freshness checks, return dictionary shapes, exception types, and cache
invalidation while enforcing ``CorporateActionStateMachine`` promotion guards.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import date, timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from corporate_actions.models import CorporateActionStage
from corporate_actions.policies import (
    DEFAULT_CANONICAL_SERIES_VERSION,
    date_from_any,
)
from corporate_actions.state_machine import CorporateActionStateMachine, StageLike
from utils.date_utils import get_shanghai_time

logger = logging.getLogger("quote_system.corporate_actions.promotion_service")


class CanonicalPromotionService:
    """Serialized owner for canonical factor promotion, rollback, and merges."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        read_service: Any = None,
        effective_governance_getter: Optional[
            Callable[[], Tuple[Dict[str, Any], Dict[str, Any]]]
        ] = None,
        cache_invalidator: Optional[Callable[..., None]] = None,
        activation_signature_resetter: Optional[Callable[[], None]] = None,
        state_machine: Optional[CorporateActionStateMachine] = None,
        canonical_mutation_lock: Optional[asyncio.Lock] = None,
        data_config: Optional[Mapping[str, Any]] = None,
    ) -> None:
        self.db_ops = db_ops
        self.read_service = read_service
        self._effective_governance_getter = effective_governance_getter
        self._cache_invalidator = cache_invalidator
        self._activation_signature_resetter = activation_signature_resetter
        self.state_machine = (
            state_machine
            if state_machine is not None
            else CorporateActionStateMachine()
        )
        self._canonical_mutation_lock = (
            canonical_mutation_lock
            if canonical_mutation_lock is not None
            else asyncio.Lock()
        )
        self.data_config: Mapping[str, Any] = (
            data_config if data_config is not None else {}
        )

    @property
    def canonical_mutation_lock(self) -> asyncio.Lock:
        """Expose the lock serializing promotion, rollback, and merges."""
        return self._canonical_mutation_lock

    def _effective_adjustment_factor_governance(
        self,
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        if self._effective_governance_getter is not None:
            return self._effective_governance_getter()
        if self.read_service is not None:
            getter = getattr(
                self.read_service,
                "effective_adjustment_factor_governance",
                None,
            )
            if callable(getter):
                return getter()
        governance = dict(
            self.data_config.get("adjustment_factor_governance") or {}
        )
        return governance, {"source": "configured_default", "error": None}

    def _invalidate_factor_cache(
        self,
        instrument_id: Optional[str] = None,
    ) -> None:
        if self._cache_invalidator is not None:
            if instrument_id is None:
                self._cache_invalidator()
            else:
                self._cache_invalidator(instrument_id)
            return
        if self.read_service is not None:
            invalidator = getattr(
                self.read_service,
                "invalidate_factor_cache",
                None,
            )
            if callable(invalidator):
                invalidator(instrument_id)

    def _reset_activation_signature(self) -> None:
        if self.read_service is not None and hasattr(
            self.read_service, "_factor_activation_signature"
        ):
            self.read_service._factor_activation_signature = None
        if self._activation_signature_resetter is not None:
            self._activation_signature_resetter()

    async def promote_a_share_canonical_adjustment_factor_candidate(
        self,
        *,
        staging_series_version: Optional[str] = None,
        target_series_version: str = DEFAULT_CANONICAL_SERIES_VERSION,
        action: str = "promote",
        activate_reads: bool = True,
        dry_run: bool = True,
        confirm: bool = False,
        from_stage: Optional[StageLike] = None,
        approved: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Serialize canonical promotion, activation, and rollback operations."""

        async with self._canonical_mutation_lock:
            return await self._promote_a_share_canonical_adjustment_factor_candidate(
                staging_series_version=staging_series_version,
                target_series_version=target_series_version,
                action=action,
                activate_reads=activate_reads,
                dry_run=dry_run,
                confirm=confirm,
                from_stage=from_stage,
                approved=approved,
            )

    async def maintain_a_share_canonical_adjustment_factor_storage(
        self,
        *,
        operation: str = "migrate_decisions",
        series_versions: Optional[Sequence[str]] = None,
        keep_recent_staging: int = 2,
        keep_recent_benchmarks: int = 5,
        endpoint_status_retention_days: int = 90,
        dry_run: bool = True,
        confirm: bool = False,
    ) -> Dict[str, Any]:
        """Migrate or retain canonical operational metadata explicitly."""

        normalized_operation = str(operation or "").strip().lower()
        if normalized_operation not in {
            "migrate_decisions", "refresh_summaries", "retention"
        }:
            raise ValueError(
                "operation must be migrate_decisions, refresh_summaries, "
                "or retention"
            )
        governance, activation = self._effective_adjustment_factor_governance()
        active_version = str(
            governance.get("canonical_series_version")
            or DEFAULT_CANONICAL_SERIES_VERSION
        ).strip()
        if normalized_operation in {"migrate_decisions", "refresh_summaries"}:
            requested_versions = sorted({
                str(value or "").strip()
                for value in (series_versions or ())
                if str(value or "").strip()
            })
            if not requested_versions:
                available = (
                    await self.db_ops.list_adjustment_factor_series_versions()
                )
                staging = [
                    value for value in available if "__staging__" in value
                ][:max(0, int(keep_recent_staging))]
                benchmarks = [
                    value for value in available if "__benchmark__" in value
                ][:max(0, int(keep_recent_benchmarks))]
                requested_versions = sorted({
                    active_version, *staging, *benchmarks,
                })
            if normalized_operation == "migrate_decisions":
                result = await self.db_ops.migrate_adjustment_factor_series_decisions(
                    series_versions=requested_versions,
                    dry_run=bool(dry_run),
                    confirm=bool(confirm),
                )
            else:
                result = await self.db_ops.refresh_adjustment_factor_series_summaries(
                    series_versions=requested_versions,
                    dry_run=bool(dry_run),
                    confirm=bool(confirm),
                )
            if not dry_run:
                self._invalidate_factor_cache()
        else:
            protected = {
                active_version,
                str(activation.get("canonical_series_version") or "").strip(),
            } - {""}
            result = (
                await self.db_ops.maintain_adjustment_factor_operational_storage(
                    active_series_version=active_version,
                    protected_series_versions=sorted(protected),
                    keep_recent_staging=int(keep_recent_staging),
                    keep_recent_benchmarks=int(keep_recent_benchmarks),
                    endpoint_status_retention_days=int(
                        endpoint_status_retention_days
                    ),
                    dry_run=bool(dry_run),
                    confirm=bool(confirm),
                )
            )
        return {
            "operation": "a_share_canonical_adjustment_factor_storage_maintenance",
            "maintenance_operation": normalized_operation,
            "active_series_version": active_version,
            "activation": activation,
            **result,
        }

    async def _promote_a_share_canonical_adjustment_factor_candidate(
        self,
        *,
        staging_series_version: Optional[str] = None,
        target_series_version: str = DEFAULT_CANONICAL_SERIES_VERSION,
        action: str = "promote",
        activate_reads: bool = True,
        dry_run: bool = True,
        confirm: bool = False,
        from_stage: Optional[StageLike] = None,
        approved: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Validate, promote, activate, or roll back the canonical read path."""

        from data_sources.a_share_factor_activation import (
            CANONICAL_DATASET,
            COMPOSITE_DATASET,
            resolve_factor_activation_path,
            write_factor_activation,
        )

        normalized_action = str(action or "").strip().lower()
        if normalized_action not in {"promote", "rollback"}:
            raise ValueError("action must be promote or rollback")
        normalized_target = str(target_series_version or "").strip()
        if not normalized_target or len(normalized_target) > 64:
            raise ValueError(
                "target_series_version must contain 1 to 64 characters"
            )
        if "__staging__" in normalized_target:
            raise ValueError(
                "target_series_version must be a stable version"
            )
        normalized_staging = str(staging_series_version or "").strip()
        governance_before, activation_before = (
            self._effective_adjustment_factor_governance()
        )
        activation_path = resolve_factor_activation_path(
            self.data_config.get("data_dir", "data")
        )
        result: Dict[str, Any] = {
            "status": "dry_run" if dry_run else "running",
            "operation": (
                "a_share_canonical_adjustment_factor_promotion"
            ),
            "action": normalized_action,
            "dry_run": bool(dry_run),
            "confirmed": bool(confirm),
            "parameters": {
                "staging_series_version": normalized_staging or None,
                "target_series_version": normalized_target,
                "activate_reads": bool(activate_reads),
            },
            "activation_before": {
                "read_dataset": governance_before.get("read_dataset"),
                "canonical_series_version": governance_before.get(
                    "canonical_series_version"
                ),
                **activation_before,
            },
            "promotion": None,
            "activation": None,
            "errors": [],
        }

        if normalized_action == "rollback":
            result["preflight"] = {
                "eligible": True,
                "target_read_dataset": COMPOSITE_DATASET,
                "canonical_rows_deleted": 0,
            }
            if dry_run:
                return result
            if not confirm:
                result.update({
                    "status": "blocked",
                    "errors": ["rollback requires confirm=true"],
                })
                return result
            activation = write_factor_activation(
                activation_path,
                read_dataset=COMPOSITE_DATASET,
                canonical_series_version=None,
                reason="operator_confirmed_canonical_rollback",
            )
            self._reset_activation_signature()
            self._invalidate_factor_cache()
            result.update({
                "status": "success",
                "activation": activation.as_dict(),
            })
            return result

        if not normalized_staging:
            raise ValueError(
                "staging_series_version is required for promotion"
            )

        effective_from_stage: StageLike = (
            from_stage if from_stage is not None else CorporateActionStage.REVIEW
        )
        if not dry_run and (from_stage is not None or approved is not None):
            # Fail fast when a caller explicitly attempts an illegal stage jump
            # or unapproved promotion before querying preflight tables.
            self.state_machine.assert_can_promote(
                effective_from_stage,
                candidate_key=normalized_staging,
                approved=bool(approved) if approved is not None else bool(confirm),
                reason="operator_confirmed_canonical_promotion",
                metadata={
                    "target_series_version": normalized_target,
                    "activate_reads": bool(activate_reads),
                },
            )

        preflight = (
            await self.db_ops.inspect_canonical_adjustment_factor_candidate(
                staging_series_version=normalized_staging,
                target_series_version=normalized_target,
                require_full_market=True,
            )
        )
        freshness: Dict[str, Any] = {
            "eligible": False,
            "candidate_end_date": None,
            "latest_completed_sessions": {},
        }
        candidate_end = date_from_any(
            (preflight.get("report") or {}).get("end_date")
        )
        freshness["candidate_end_date"] = (
            candidate_end.isoformat() if candidate_end else None
        )
        now = get_shanghai_time()
        completed_session_cutoff = (
            now.date() + timedelta(days=1)
            if now.hour >= 18
            else now.date()
        )
        latest_sessions: List[date] = []
        for exchange in ("SSE", "SZSE"):
            latest = date_from_any(
                await self.db_ops.get_previous_trading_day(
                    exchange,
                    completed_session_cutoff,
                )
            )
            freshness["latest_completed_sessions"][exchange] = (
                latest.isoformat() if latest else None
            )
            if latest is not None:
                latest_sessions.append(latest)
        freshness["eligible"] = bool(
            candidate_end is not None
            and len(latest_sessions) == 2
            and candidate_end >= max(latest_sessions)
        )
        preflight_errors = list(preflight.get("errors") or [])
        if not freshness["eligible"]:
            preflight_errors.append(
                "candidate does not cover the latest completed SSE/SZSE "
                "trading session"
            )
        preflight["freshness"] = freshness
        preflight["errors"] = preflight_errors
        preflight["eligible"] = bool(
            preflight.get("eligible") and freshness["eligible"]
        )
        result["preflight"] = preflight
        if dry_run:
            result["status"] = (
                "dry_run" if preflight["eligible"] else "blocked"
            )
            return result
        if not confirm:
            result.update({
                "status": "blocked",
                "errors": ["promotion requires confirm=true"],
            })
            return result
        if not preflight["eligible"]:
            result.update({
                "status": "blocked",
                "errors": preflight_errors,
            })
            return result

        self.state_machine.assert_can_promote(
            effective_from_stage,
            candidate_key=normalized_staging,
            approved=bool(approved) if approved is not None else True,
            reason="operator_confirmed_canonical_promotion",
            metadata={
                "target_series_version": normalized_target,
                "activate_reads": bool(activate_reads),
            },
        )

        promotion = (
            await self.db_ops.promote_canonical_adjustment_factor_series(
                staging_series_version=normalized_staging,
                target_series_version=normalized_target,
            )
        )
        self.state_machine.record_transition(
            effective_from_stage,
            CorporateActionStage.CANONICAL_PROMOTION,
            candidate_key=normalized_staging,
            approved=True,
            promoted=True,
            reason="canonical_series_promoted",
            metadata={
                "target_series_version": normalized_target,
                "activate_reads": bool(activate_reads),
            },
        )
        result["promotion"] = promotion
        # Promotion replaces rows behind the same dataset/version cache key.
        # Clear cached reads even when activation is intentionally unchanged.
        self._invalidate_factor_cache()
        if activate_reads:
            try:
                activation = write_factor_activation(
                    activation_path,
                    read_dataset=CANONICAL_DATASET,
                    canonical_series_version=normalized_target,
                    reason="operator_confirmed_canonical_promotion",
                )
                self._reset_activation_signature()
                result["activation"] = activation.as_dict()
            except Exception as exc:
                logger.exception(
                    "[CanonicalPromotionService] Canonical series was promoted "
                    "but read activation failed: %s",
                    exc,
                )
                result.update({
                    "status": "partial",
                    "errors": [
                        "canonical series promoted but activation failed: "
                        f"{exc}"
                    ],
                })
                return result
        result["status"] = "success"
        return result

    async def merge_promoted_canonical_target(
        self,
        *,
        active_canonical_version: str,
        staging_version: str,
        canonical_scope_ids: Sequence[str],
    ) -> Dict[str, Any]:
        """Merge a targeted candidate while serializing against promotion."""

        async with self._canonical_mutation_lock:
            latest_governance, _ = (
                self._effective_adjustment_factor_governance()
            )
            latest_active_series = (
                str(
                    latest_governance.get("canonical_series_version") or ""
                ).strip()
                if str(latest_governance.get("read_dataset") or "").strip().lower()
                == "canonical"
                else ""
            )
            if (
                latest_active_series != active_canonical_version
                or not latest_active_series
            ):
                raise RuntimeError(
                    "runtime canonical activation changed during "
                    "daily maintenance; targeted merge aborted"
                )
            return await self.db_ops.merge_canonical_adjustment_factor_subset(
                staging_series_version=staging_version,
                target_series_version=active_canonical_version,
                expected_instrument_ids=canonical_scope_ids,
            )

    async def _merge_promoted_canonical_target(
        self,
        *,
        active_canonical_version: str,
        staging_version: str,
        canonical_scope_ids: Sequence[str],
    ) -> Dict[str, Any]:
        """Compatibility alias matching legacy DataManager naming."""
        return await self.merge_promoted_canonical_target(
            active_canonical_version=active_canonical_version,
            staging_version=staging_version,
            canonical_scope_ids=canonical_scope_ids,
        )
