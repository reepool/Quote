"""Canonical adjustment-factor promotion, summary refresh, and subset merge repository."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence

from sqlalchemy import delete, func, update
from sqlalchemy.future import select
from sqlalchemy.orm import aliased

from utils import config_manager as default_config_manager
from utils import db_logger as default_db_logger
from utils.date_utils import get_shanghai_time

from ..connection import db_manager as default_db_manager
from ..models import (
    AdjustmentFactorCanonicalDB,
    AdjustmentFactorDecisionDB,
    AdjustmentFactorInstrumentStatusDB,
    AdjustmentFactorSeriesStatusDB,
    CorporateActionInstrumentStatusDB,
)
from .canonical_factor_repository import CanonicalFactorRepository


class CanonicalFactorPromotionRepository:
    """Repository for CAS canonical factor promotion, summary maintenance, and subset merges."""

    def __init__(
        self,
        db: Any = None,
        session_provider: Any = None,
        sync_session_provider: Any = None,
        db_logger: Any = None,
        config_manager: Any = None,
        canonical_repo: Optional[CanonicalFactorRepository] = None,
    ) -> None:
        self.db = db if db is not None else default_db_manager
        self._session_provider = session_provider
        self._sync_session_provider = sync_session_provider
        self.db_logger = db_logger if db_logger is not None else default_db_logger
        self.config_manager = (
            config_manager if config_manager is not None else default_config_manager
        )
        self._canonical_repo = canonical_repo

    def _get_canonical_repo(self) -> CanonicalFactorRepository:
        if self._canonical_repo is None:
            self._canonical_repo = CanonicalFactorRepository(
                db=self.db,
                session_provider=self.get_async_session,
                sync_session_provider=self._sync_session_provider,
                db_logger=self.db_logger,
                config_manager=self.config_manager,
                promotion_repo=self,
            )
        return self._canonical_repo

    def _ensure_db_initialized(self) -> None:
        if not self.db.TaskAsyncSessionLocal or not self.db.ApiAsyncSessionLocal:
            self.db.initialize()

    def get_async_session(self, workload: Optional[str] = None):
        """Return an async session routed across api/task pools."""
        if self._session_provider is not None:
            if workload is None:
                return self._session_provider()
            try:
                return self._session_provider(workload=workload)
            except TypeError:
                return self._session_provider()
        self._ensure_db_initialized()
        if workload is None:
            return self.db.get_async_session()
        return self.db.get_async_session(workload=workload)

    @staticmethod
    def _coerce_date_value(value: Any) -> Optional[date]:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        try:
            return datetime.fromisoformat(str(value)[:10]).date()
        except Exception:
            return None

    async def _canonical_factor_fingerprint_in_session(
        self,
        session: Any,
        *,
        series_version: str,
    ) -> Dict[str, Any]:
        """Return a stable factor-row identity and economics fingerprint."""

        rows = (await session.execute(select(
            AdjustmentFactorCanonicalDB.instrument_id,
            AdjustmentFactorCanonicalDB.ex_date,
            AdjustmentFactorCanonicalDB.factor,
            AdjustmentFactorCanonicalDB.cumulative_factor,
            AdjustmentFactorCanonicalDB.selected_source,
            AdjustmentFactorCanonicalDB.source_profile,
            AdjustmentFactorCanonicalDB.quality_status,
            AdjustmentFactorCanonicalDB.evidence_count,
        ).where(
            AdjustmentFactorCanonicalDB.series_version == series_version
        ).order_by(
            AdjustmentFactorCanonicalDB.instrument_id,
            AdjustmentFactorCanonicalDB.ex_date,
        ))).all()
        digest = hashlib.sha256()
        for values in rows:
            digest.update(json.dumps(
                [str(value) if value is not None else None for value in values],
                ensure_ascii=True,
                separators=(",", ":"),
            ).encode("utf-8"))
            digest.update(b"\n")
        return {"row_count": len(rows), "sha256": digest.hexdigest()}

    async def _refresh_adjustment_factor_series_summary_in_session(
        self,
        session: Any,
        *,
        series_row: AdjustmentFactorSeriesStatusDB,
        decision_rows: Optional[Sequence[Mapping[str, Any]]] = None,
        apply: bool,
    ) -> Dict[str, Any]:
        """Rebuild one bounded series summary without touching factor rows."""

        from data_sources.a_share_canonical_operations import (
            compact_canonical_report,
            summarize_canonical_decisions,
        )

        series_version = series_row.series_version
        try:
            report = json.loads(series_row.report_json or "{}")
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                f"invalid series report JSON for {series_version}"
            ) from exc
        if decision_rows is None:
            decision_models = (await session.execute(select(
                AdjustmentFactorDecisionDB
            ).where(
                AdjustmentFactorDecisionDB.series_version == series_version
            ).order_by(
                AdjustmentFactorDecisionDB.instrument_id,
                AdjustmentFactorDecisionDB.start_date,
                AdjustmentFactorDecisionDB.segment_id,
            ))).scalars().all()
            normalized_decisions = [
                self._get_canonical_repo()._adjustment_factor_decision_dict(item)
                for item in decision_models
            ]
        else:
            normalized_decisions = [dict(item) for item in decision_rows]
        status_models = (await session.execute(select(
            AdjustmentFactorInstrumentStatusDB
        ).where(
            AdjustmentFactorInstrumentStatusDB.series_version == series_version
        ).order_by(
            AdjustmentFactorInstrumentStatusDB.instrument_id
        ))).scalars().all()
        status_rows = [{
            "instrument_id": item.instrument_id,
            "coverage_status": item.coverage_status,
            "event_count": item.event_count,
        } for item in status_models]
        factor_before = await self._canonical_factor_fingerprint_in_session(
            session, series_version=series_version
        )
        summary = summarize_canonical_decisions(
            normalized_decisions,
            instrument_statuses=status_rows,
        )
        coverage_refresh_status = "recomputed"
        if not status_rows:
            coverage_refresh_status = "preserved_no_instrument_statuses"
            preserved_coverage = (
                series_row.coverage_ratio
                if series_row.coverage_ratio is not None
                else report.get("coverage_ratio")
            )
            preserved_completeness = report.get("overall_completeness")
            summary["coverage_ratio"] = float(preserved_coverage or 0.0)
            if isinstance(preserved_completeness, Mapping):
                summary["overall_completeness"] = dict(
                    preserved_completeness
                )
        refreshed_instrument_count = (
            len(status_rows)
            if status_rows
            else int(
                report.get("instrument_count")
                or series_row.instrument_count
                or 0
            )
        )
        source_priority = report.get("source_priority")
        if source_priority is None:
            try:
                source_priority = json.loads(
                    series_row.source_priority_json or "[]"
                )
            except json.JSONDecodeError:
                source_priority = []
        refreshed_report = compact_canonical_report({
            **report,
            **summary,
            "status": series_row.status,
            "promotion_eligible": bool(series_row.promotion_eligible),
            "source_priority": source_priority,
            "start_date": report.get("start_date") or series_row.start_date,
            "end_date": report.get("end_date") or series_row.end_date,
            "instrument_count": refreshed_instrument_count,
            "row_count": factor_before["row_count"],
            "coverage_refresh_status": coverage_refresh_status,
            "max_cumulative_error_pct": (
                report.get("max_cumulative_error_pct")
                if report.get("max_cumulative_error_pct") is not None
                else series_row.max_cumulative_error_pct
            ),
        })
        before = {
            "coverage_ratio": float(series_row.coverage_ratio or 0.0),
            "conflict_count": int(series_row.conflict_count or 0),
            "overall_completeness": report.get("overall_completeness"),
            "decision_count": int(report.get("decision_count") or 0),
        }
        after = {
            "coverage_ratio": float(summary["coverage_ratio"]),
            "conflict_count": int(summary["conflict_count"]),
            "overall_completeness": summary["overall_completeness"],
            "decision_count": int(summary["decision_count"]),
            "low_confidence_segment_count": int(
                summary["low_confidence_segment_count"]
            ),
            "historical_single_source_segment_count": int(
                summary["historical_single_source_segment_count"]
            ),
            "coverage_refresh_status": coverage_refresh_status,
        }
        if apply:
            values = self._get_canonical_repo()._adjustment_factor_series_status_values(
                refreshed_report
            )
            for key, value in values.items():
                setattr(series_row, key, value)
            series_row.updated_at = get_shanghai_time()
            await session.flush()
        factor_after = await self._canonical_factor_fingerprint_in_session(
            session, series_version=series_version
        )
        if factor_after != factor_before:
            raise RuntimeError(
                "canonical factor rows changed during summary refresh for "
                f"{series_version}"
            )
        return {
            "before": before,
            "after": after,
            "factor_rows": factor_after,
            "factor_rows_unchanged": True,
        }

    async def refresh_adjustment_factor_series_summaries(
        self,
        *,
        series_versions: Sequence[str],
        dry_run: bool = True,
        confirm: bool = False,
    ) -> Dict[str, Any]:
        """Preview or apply canonical summary repair for normalized series."""

        normalized_versions = sorted({
            str(value or "").strip() for value in series_versions
            if str(value or "").strip()
        })
        if not dry_run and not confirm:
            raise ValueError("summary refresh apply requires confirm=true")
        result: Dict[str, Any] = {
            "status": "dry_run" if dry_run else "success",
            "dry_run": bool(dry_run),
            "confirmed": bool(confirm),
            "versions": [],
            "refreshed_summaries": 0,
        }
        async with self.get_async_session() as session:
            for series_version in normalized_versions:
                row = await session.get(
                    AdjustmentFactorSeriesStatusDB, series_version
                )
                if row is None:
                    result["versions"].append({
                        "series_version": series_version,
                        "status": "missing",
                    })
                    continue
                refresh = await self._refresh_adjustment_factor_series_summary_in_session(
                    session,
                    series_row=row,
                    apply=not dry_run,
                )
                result["versions"].append({
                    "series_version": series_version,
                    "status": "refreshed" if not dry_run else "preview",
                    **refresh,
                })
                if not dry_run:
                    result["refreshed_summaries"] += 1
            if dry_run:
                await session.rollback()
            else:
                await session.commit()
        if any(
            item.get("status") == "missing" for item in result["versions"]
        ):
            result["status"] = "partial"
        return result

    async def maintain_adjustment_factor_operational_storage(
        self,
        *,
        active_series_version: str,
        protected_series_versions: Optional[Sequence[str]] = None,
        keep_recent_staging: int = 2,
        keep_recent_benchmarks: int = 5,
        endpoint_status_retention_days: int = 90,
        dry_run: bool = True,
        confirm: bool = False,
    ) -> Dict[str, Any]:
        """Preview or apply protected canonical operational retention."""

        active_version = str(active_series_version or "").strip()
        if not active_version:
            raise ValueError("active_series_version is required")
        if not dry_run and not confirm:
            raise ValueError("retention apply requires confirm=true")
        keep_staging = max(0, int(keep_recent_staging))
        keep_benchmarks = max(0, int(keep_recent_benchmarks))
        retention_days = max(1, int(endpoint_status_retention_days))
        cutoff = get_shanghai_time().replace(tzinfo=None) - timedelta(
            days=retention_days
        )

        async with self.get_async_session() as session:
            series_rows = (await session.execute(
                select(AdjustmentFactorSeriesStatusDB).order_by(
                    AdjustmentFactorSeriesStatusDB.updated_at.desc(),
                    AdjustmentFactorSeriesStatusDB.created_at.desc(),
                )
            )).scalars().all()
            staging_rows = [
                row for row in series_rows
                if "__staging__" in row.series_version
            ]
            benchmark_rows = [
                row for row in series_rows
                if "__benchmark__" in row.series_version
            ]
            protected_versions = {
                active_version,
                *(
                    str(value or "").strip()
                    for value in (protected_series_versions or ())
                    if str(value or "").strip()
                ),
            }
            protected_versions.update(
                row.series_version for row in staging_rows[:keep_staging]
            )
            protected_versions.update(
                row.series_version for row in benchmark_rows[:keep_benchmarks]
            )
            candidate_versions = sorted({
                row.series_version
                for row in [*staging_rows, *benchmark_rows]
                if row.series_version not in protected_versions
            })

            async def _count(model: Any, versions: Sequence[str]) -> int:
                if not versions:
                    return 0
                return int(await session.scalar(
                    select(func.count()).select_from(model).where(
                        model.series_version.in_(versions)
                    )
                ) or 0)

            factor_rows = await _count(
                AdjustmentFactorCanonicalDB, candidate_versions
            )
            decision_rows = await _count(
                AdjustmentFactorDecisionDB, candidate_versions
            )
            instrument_status_rows = await _count(
                AdjustmentFactorInstrumentStatusDB, candidate_versions
            )
            report_bytes = sum(
                len((row.report_json or "").encode("utf-8"))
                for row in series_rows
                if row.series_version in candidate_versions
            )
            ranked_endpoint_rows = select(
                CorporateActionInstrumentStatusDB.id.label("id"),
                func.row_number().over(
                    partition_by=(
                        CorporateActionInstrumentStatusDB.instrument_id,
                        CorporateActionInstrumentStatusDB.source,
                        CorporateActionInstrumentStatusDB.source_profile,
                    ),
                    order_by=(
                        CorporateActionInstrumentStatusDB.last_attempt_at.desc(),
                        CorporateActionInstrumentStatusDB.id.desc(),
                    ),
                ).label("recency_rank"),
            ).subquery()
            latest_endpoint_ids = select(
                ranked_endpoint_rows.c.id
            ).where(ranked_endpoint_rows.c.recency_rank == 1)
            endpoint_row = aliased(CorporateActionInstrumentStatusDB)
            covering_row = aliased(CorporateActionInstrumentStatusDB)
            dominated_endpoint_ids = select(endpoint_row.id).where(
                endpoint_row.last_attempt_at < cutoff,
                endpoint_row.id.not_in(latest_endpoint_ids),
                select(covering_row.id).where(
                    covering_row.id != endpoint_row.id,
                    covering_row.instrument_id == endpoint_row.instrument_id,
                    covering_row.source == endpoint_row.source,
                    covering_row.source_profile == endpoint_row.source_profile,
                    covering_row.requested_start_date
                    <= endpoint_row.requested_start_date,
                    covering_row.requested_end_date
                    >= endpoint_row.requested_end_date,
                    covering_row.coverage_status.in_((
                        "complete_with_events",
                        "complete_no_events",
                    )),
                ).exists(),
            )
            endpoint_filter = CorporateActionInstrumentStatusDB.id.in_(
                dominated_endpoint_ids
            )
            endpoint_status_rows = int(await session.scalar(
                select(func.count()).select_from(
                    CorporateActionInstrumentStatusDB
                ).where(endpoint_filter)
            ) or 0)
            result = {
                "status": "dry_run" if dry_run else "success",
                "dry_run": bool(dry_run),
                "confirmed": bool(confirm),
                "active_series_version": active_version,
                "protected_versions": sorted(protected_versions),
                "candidate_versions": candidate_versions,
                "candidate_counts": {
                    "series_statuses": len(candidate_versions),
                    "canonical_factors": factor_rows,
                    "decisions": decision_rows,
                    "instrument_statuses": instrument_status_rows,
                    "endpoint_statuses": endpoint_status_rows,
                    "report_bytes": report_bytes,
                },
                "policy": {
                    "keep_recent_staging": keep_staging,
                    "keep_recent_benchmarks": keep_benchmarks,
                    "endpoint_status_retention_days": retention_days,
                    "endpoint_latest_and_nondominated_intervals_protected": True,
                },
            }
            if dry_run:
                await session.rollback()
                return result
            if candidate_versions:
                for model in (
                    AdjustmentFactorCanonicalDB,
                    AdjustmentFactorDecisionDB,
                    AdjustmentFactorInstrumentStatusDB,
                ):
                    await session.execute(delete(model).where(
                        model.series_version.in_(candidate_versions)
                    ))
                await session.execute(
                    delete(AdjustmentFactorSeriesStatusDB).where(
                        AdjustmentFactorSeriesStatusDB.series_version.in_(
                            candidate_versions
                        )
                    )
                )
            await session.execute(
                delete(CorporateActionInstrumentStatusDB).where(
                    endpoint_filter
                )
            )
            await session.commit()
            return result

    @staticmethod
    def _canonical_candidate_validation_errors(
        *,
        staging_series_version: str,
        target_series_version: str,
        persisted_status: str,
        report: Mapping[str, Any],
        canonical_row_count: int,
        canonical_instrument_ids: set[str],
        status_rows: Sequence[Mapping[str, Any]],
        decision_count: int,
        decision_instrument_ids: Optional[set[str]] = None,
        require_full_market: bool,
    ) -> List[str]:
        errors: List[str] = []
        if staging_series_version == target_series_version:
            errors.append("staging and target series versions must differ")
        staging_prefix, separator, staging_token = staging_series_version.partition(
            "__staging__"
        )
        expected_prefix = (
            target_series_version[
                : 64 - len("__staging__") - len(staging_token)
            ]
            if separator and staging_token
            else ""
        )
        if (
            not separator
            or not staging_token
            or len(staging_series_version) > 64
            or staging_prefix != expected_prefix
        ):
            errors.append("staging version does not belong to target version")

        expected_status = (
            "validated_staging"
            if require_full_market
            else "validated_incremental_staging"
        )
        if persisted_status != expected_status:
            errors.append(
                f"staging status must be {expected_status}, "
                f"got {persisted_status or 'missing'}"
            )
        eligibility_key = (
            "candidate_promotion_eligible"
            if require_full_market
            else "incremental_merge_eligible"
        )
        if not bool(report.get(eligibility_key)):
            errors.append(f"{eligibility_key} is false")

        gates = report.get("blocking_quality_gates") or {}
        expected_gate_names = (
            (
                "full_market_scope",
                "no_cninfo_pending_factor_events",
                "no_historical_factor_gaps",
                "no_unverified_tdx_fallback",
                "no_blocked_selection_segments",
                "candidate_write_success",
            )
            if require_full_market
            else (
                "no_cninfo_pending_factor_events",
                "no_historical_factor_gaps",
                "no_unverified_tdx_fallback",
                "no_blocked_selection_segments",
                "candidate_write_success",
            )
        )
        missing = sorted(
            gate_name
            for gate_name in expected_gate_names
            if gate_name not in gates
        )
        failed = sorted(
            gate_name
            for gate_name in expected_gate_names
            if gate_name in gates and not bool(gates[gate_name])
        )
        if missing or failed:
            errors.append(
                "blocking quality gates are incomplete or failed: "
                f"missing={missing or []}, failed={failed or []}"
            )
        if require_full_market and not bool(gates.get("full_market_scope")):
            errors.append("candidate is not a full-market build")

        report_row_count = int(report.get("row_count") or 0)
        report_instrument_count = int(report.get("instrument_count") or 0)
        if report_row_count != canonical_row_count:
            errors.append(
                "canonical row count mismatch: "
                f"report={report_row_count} persisted={canonical_row_count}"
            )
        if report_instrument_count != len(status_rows):
            errors.append(
                "instrument status count mismatch: "
                f"report={report_instrument_count} persisted={len(status_rows)}"
            )

        incomplete_ids = sorted({
            str(row.get("instrument_id") or "").strip()
            for row in status_rows
            if str(row.get("coverage_status") or "").strip()
            not in {"complete_with_events", "complete_no_events"}
        } - {""})
        if incomplete_ids:
            errors.append(
                f"incomplete instrument statuses: {incomplete_ids[:20]}"
            )
        event_count = sum(int(row.get("event_count") or 0) for row in status_rows)
        if event_count != canonical_row_count:
            errors.append(
                "instrument event count mismatch: "
                f"statuses={event_count} persisted={canonical_row_count}"
            )
        event_status_ids = {
            str(row.get("instrument_id") or "").strip()
            for row in status_rows
            if str(row.get("coverage_status") or "").strip()
            == "complete_with_events"
        } - {""}
        if event_status_ids != canonical_instrument_ids:
            errors.append(
                "event-bearing instrument coverage does not match canonical rows"
            )
        normalized_decision_ids = {
            str(value or "").strip()
            for value in (decision_instrument_ids or set())
            if str(value or "").strip()
        }
        covered_status_ids = {
            str(row.get("instrument_id") or "").strip()
            for row in status_rows
            if str(row.get("coverage_status") or "").strip()
            in {"complete_with_events", "complete_no_events"}
        } - {""}
        if covered_status_ids != normalized_decision_ids:
            errors.append(
                "covered instrument scope does not match normalized decisions"
            )
        if int(report.get("blocked_segment_count") or 0) != 0:
            errors.append("candidate contains blocked selection segments")
        expected_decision_count = (
            int(report.get("decision_count") or 0)
            if (
                report.get("decision_count") is not None
                or report.get("decision_storage")
                == "adjustment_factor_decisions"
            )
            else len(report.get("decisions") or [])
            if "decisions" in report
            else None
        )
        if (
            expected_decision_count is not None
            and expected_decision_count != decision_count
        ):
            errors.append(
                "canonical decision count mismatch: "
                f"report={expected_decision_count} persisted={decision_count}"
            )
        return errors

    async def _inspect_canonical_candidate_in_session(
        self,
        session: Any,
        *,
        staging_series_version: str,
        target_series_version: str,
        require_full_market: bool,
    ) -> Dict[str, Any]:
        series_row = await session.get(
            AdjustmentFactorSeriesStatusDB,
            staging_series_version,
        )
        if series_row is None:
            return {
                "eligible": False,
                "errors": ["staging series status is missing"],
                "report": {},
                "persisted_status": "missing",
                "status_models": [],
                "status_rows": [],
                "canonical_row_count": 0,
                "canonical_instrument_ids": set(),
                "instrument_status_count": 0,
                "decision_count": 0,
                "complete_with_events": 0,
                "complete_no_events": 0,
            }
        try:
            report = json.loads(series_row.report_json or "{}")
        except json.JSONDecodeError:
            report = {}
        status_models = (await session.execute(
            select(AdjustmentFactorInstrumentStatusDB).where(
                AdjustmentFactorInstrumentStatusDB.series_version
                == staging_series_version
            )
        )).scalars().all()
        status_rows = [{
            "instrument_id": row.instrument_id,
            "coverage_status": row.coverage_status,
            "event_count": row.event_count,
        } for row in status_models]
        canonical_row_count = int(await session.scalar(
            select(func.count()).select_from(
                AdjustmentFactorCanonicalDB
            ).where(
                AdjustmentFactorCanonicalDB.series_version
                == staging_series_version
            )
        ) or 0)
        canonical_instrument_ids = {
            str(value)
            for value in (await session.execute(
                select(
                    AdjustmentFactorCanonicalDB.instrument_id
                ).where(
                    AdjustmentFactorCanonicalDB.series_version
                    == staging_series_version
                ).distinct()
            )).scalars().all()
        }
        decision_count = int(await session.scalar(
            select(func.count()).select_from(
                AdjustmentFactorDecisionDB
            ).where(
                AdjustmentFactorDecisionDB.series_version
                == staging_series_version
            )
        ) or 0)
        decision_instrument_ids = {
            str(value)
            for value in (await session.execute(
                select(
                    AdjustmentFactorDecisionDB.instrument_id
                ).where(
                    AdjustmentFactorDecisionDB.series_version
                    == staging_series_version
                ).distinct()
            )).scalars().all()
        }
        errors = self._canonical_candidate_validation_errors(
            staging_series_version=staging_series_version,
            target_series_version=target_series_version,
            persisted_status=str(series_row.status or ""),
            report=report,
            canonical_row_count=canonical_row_count,
            canonical_instrument_ids=canonical_instrument_ids,
            status_rows=status_rows,
            decision_count=decision_count,
            decision_instrument_ids=decision_instrument_ids,
            require_full_market=require_full_market,
        )
        return {
            "eligible": not errors,
            "errors": errors,
            "report": report,
            "persisted_status": str(series_row.status or ""),
            "status_models": status_models,
            "status_rows": status_rows,
            "canonical_row_count": canonical_row_count,
            "canonical_instrument_ids": canonical_instrument_ids,
            "instrument_status_count": len(status_rows),
            "decision_count": decision_count,
            "complete_with_events": sum(
                row["coverage_status"] == "complete_with_events"
                for row in status_rows
            ),
            "complete_no_events": sum(
                row["coverage_status"] == "complete_no_events"
                for row in status_rows
            ),
        }

    async def inspect_canonical_adjustment_factor_candidate(
        self,
        *,
        staging_series_version: str,
        target_series_version: str,
        require_full_market: bool = True,
    ) -> Dict[str, Any]:
        """Recount and validate one persisted canonical staging candidate."""

        async with self.get_async_session() as session:
            state = await self._inspect_canonical_candidate_in_session(
                session,
                staging_series_version=staging_series_version,
                target_series_version=target_series_version,
                require_full_market=require_full_market,
            )
            return {
                key: value
                for key, value in state.items()
                if key not in {
                    "status_models",
                    "canonical_instrument_ids",
                }
            }

    async def promote_canonical_adjustment_factor_series(
        self,
        *,
        staging_series_version: str,
        target_series_version: str,
        report: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, int]:
        """Atomically replace one production series from a validated staging version."""
        async with self.get_async_session() as session:
            state = await self._inspect_canonical_candidate_in_session(
                session,
                staging_series_version=staging_series_version,
                target_series_version=target_series_version,
                require_full_market=True,
            )
            if not state["eligible"]:
                raise RuntimeError(
                    "canonical promotion validation failed: "
                    + "; ".join(state["errors"])
                )
            staging_rows = (await session.execute(
                select(AdjustmentFactorCanonicalDB).where(
                    AdjustmentFactorCanonicalDB.series_version == staging_series_version
                )
            )).scalars().all()
            staging_statuses = state["status_models"]
            staging_decisions = (await session.execute(
                select(AdjustmentFactorDecisionDB).where(
                    AdjustmentFactorDecisionDB.series_version
                    == staging_series_version
                )
            )).scalars().all()

            await session.execute(delete(AdjustmentFactorCanonicalDB).where(
                AdjustmentFactorCanonicalDB.series_version == target_series_version
            ))
            await session.execute(delete(AdjustmentFactorInstrumentStatusDB).where(
                AdjustmentFactorInstrumentStatusDB.series_version == target_series_version
            ))
            await session.execute(delete(AdjustmentFactorDecisionDB).where(
                AdjustmentFactorDecisionDB.series_version == target_series_version
            ))
            for row in staging_rows:
                session.add(AdjustmentFactorCanonicalDB(
                    instrument_id=row.instrument_id,
                    ex_date=row.ex_date,
                    series_version=target_series_version,
                    factor=row.factor,
                    cumulative_factor=row.cumulative_factor,
                    selected_source=row.selected_source,
                    source_profile=row.source_profile,
                    quality_status=row.quality_status,
                    evidence_count=row.evidence_count,
                ))
            for row in staging_statuses:
                session.add(AdjustmentFactorInstrumentStatusDB(
                    instrument_id=row.instrument_id,
                    series_version=target_series_version,
                    source=row.source,
                    coverage_status=row.coverage_status,
                    event_count=row.event_count,
                    start_date=row.start_date,
                    end_date=row.end_date,
                    ingestion_run_id=row.ingestion_run_id,
                ))
            for row in staging_decisions:
                session.add(AdjustmentFactorDecisionDB(
                    series_version=target_series_version,
                    instrument_id=row.instrument_id,
                    segment_id=row.segment_id,
                    start_date=row.start_date,
                    end_date=row.end_date,
                    selected_source=row.selected_source,
                    confidence=row.confidence,
                    reason=row.reason,
                    reset_at_start=row.reset_at_start,
                    decision_json=row.decision_json,
                ))

            target_report = {
                **state["report"],
                "series_version": target_series_version,
                "staging_series_version": staging_series_version,
                "status": "promoted",
                "promotion_eligible": True,
                "promotion": {
                    "staging_series_version": staging_series_version,
                    "promoted_at": get_shanghai_time().isoformat(),
                    "canonical_rows": len(staging_rows),
                    "instrument_statuses": len(staging_statuses),
                },
            }
            from data_sources.a_share_canonical_operations import (
                compact_canonical_report,
            )
            target_report = compact_canonical_report(target_report)
            existing = await session.get(
                AdjustmentFactorSeriesStatusDB, target_series_version
            )
            values = self._get_canonical_repo()._adjustment_factor_series_status_values(target_report)
            values["row_count"] = len(staging_rows)
            if existing is None:
                session.add(AdjustmentFactorSeriesStatusDB(
                    series_version=target_series_version, **values
                ))
            else:
                for key, value in values.items():
                    setattr(existing, key, value)
                existing.updated_at = get_shanghai_time()
            await session.commit()
            return {
                "canonical_rows": len(staging_rows),
                "instrument_statuses": len(staging_statuses),
            }

    async def merge_canonical_adjustment_factor_subset(
        self,
        *,
        staging_series_version: str,
        target_series_version: str,
        expected_instrument_ids: Sequence[str],
    ) -> Dict[str, int]:
        """Atomically merge a validated targeted staging candidate."""

        expected_ids = sorted({
            str(value or "").strip()
            for value in expected_instrument_ids
            if str(value or "").strip()
        })
        if not expected_ids:
            raise ValueError("expected_instrument_ids must not be empty")
        expected_id_set = set(expected_ids)
        async with self.get_async_session() as session:
            state = await self._inspect_canonical_candidate_in_session(
                session,
                staging_series_version=staging_series_version,
                target_series_version=target_series_version,
                require_full_market=False,
            )
            staged_ids = sorted({
                str(row.get("instrument_id") or "").strip()
                for row in state["status_rows"]
                if str(row.get("instrument_id") or "").strip()
            })
            if staged_ids != expected_ids:
                state["errors"].append(
                    "targeted staging scope does not match expected instruments"
                )
                state["eligible"] = False
            target_status = await session.get(
                AdjustmentFactorSeriesStatusDB,
                target_series_version,
            )
            if (
                target_status is None
                or target_status.status != "promoted"
                or not target_status.promotion_eligible
            ):
                state["errors"].append(
                    "target canonical version is not promoted and active-ready"
                )
                state["eligible"] = False
            target_generation = (
                target_status.updated_at
                if target_status is not None
                else None
            )
            if target_status is not None and target_generation is None:
                state["errors"].append(
                    "target canonical version has no generation timestamp"
                )
                state["eligible"] = False
            target_status_models = (await session.execute(
                select(AdjustmentFactorInstrumentStatusDB).where(
                    AdjustmentFactorInstrumentStatusDB.series_version
                    == target_series_version,
                    AdjustmentFactorInstrumentStatusDB.instrument_id.in_(
                        expected_ids
                    ),
                )
            )).scalars().all()
            staged_status_by_id = {
                row.instrument_id: row for row in state["status_models"]
            }
            target_status_by_id = {
                row.instrument_id: row for row in target_status_models
            }
            missing_staged_ids = sorted(
                expected_id_set - set(staged_status_by_id)
            )
            if missing_staged_ids:
                state["errors"].append(
                    "targeted staging coverage is missing instruments: "
                    f"{missing_staged_ids[:20]}"
                )
                state["eligible"] = False
            end_regressed_ids: List[str] = []
            start_regressed_ids: List[str] = []
            for instrument_id in expected_ids:
                staged_status = staged_status_by_id.get(instrument_id)
                target_status_row = target_status_by_id.get(instrument_id)
                if staged_status is None or target_status_row is None:
                    continue
                target_end = self._coerce_date_value(
                    target_status_row.end_date
                )
                staged_end = self._coerce_date_value(staged_status.end_date)
                if (
                    target_end is not None
                    and (staged_end is None or staged_end < target_end)
                ):
                    end_regressed_ids.append(instrument_id)
                target_start = self._coerce_date_value(
                    target_status_row.start_date
                )
                staged_start = self._coerce_date_value(
                    staged_status.start_date
                )
                if (
                    target_start is not None
                    and (staged_start is None or staged_start > target_start)
                ):
                    start_regressed_ids.append(instrument_id)
            if end_regressed_ids:
                state["errors"].append(
                    "targeted staging coverage end regresses for instruments: "
                    f"{end_regressed_ids[:20]}"
                )
                state["eligible"] = False
            if start_regressed_ids:
                state["errors"].append(
                    "targeted staging coverage start regresses for instruments: "
                    f"{start_regressed_ids[:20]}"
                )
                state["eligible"] = False
            if not state["eligible"]:
                raise RuntimeError(
                    "canonical incremental merge validation failed: "
                    + "; ".join(state["errors"])
                )

            from data_sources.a_share_canonical_operations import (
                extract_canonical_report_decisions,
            )

            try:
                target_report = json.loads(target_status.report_json or "{}")
            except json.JSONDecodeError as exc:
                raise RuntimeError(
                    "canonical target report contains invalid JSON"
                ) from exc
            legacy_decisions = extract_canonical_report_decisions(target_report)
            if legacy_decisions:
                saved = await self._get_canonical_repo()._replace_adjustment_factor_decisions_in_session(
                    session,
                    series_version=target_series_version,
                    decisions=legacy_decisions,
                )
                await session.flush()
                persisted_count = int(await session.scalar(
                    select(func.count()).select_from(
                        AdjustmentFactorDecisionDB
                    ).where(
                        AdjustmentFactorDecisionDB.series_version
                        == target_series_version
                    )
                ) or 0)
                if saved != len(legacy_decisions) or persisted_count != saved:
                    raise RuntimeError(
                        "canonical target decision migration failed before merge"
                    )
            else:
                expected_decision_count = target_report.get("decision_count")
                if expected_decision_count is not None:
                    persisted_count = int(await session.scalar(
                        select(func.count()).select_from(
                            AdjustmentFactorDecisionDB
                        ).where(
                            AdjustmentFactorDecisionDB.series_version
                            == target_series_version
                        )
                    ) or 0)
                    if persisted_count != int(expected_decision_count):
                        raise RuntimeError(
                            "canonical target decision migration is incomplete "
                            "before merge"
                        )

            # Claim the target generation before deleting any rows.  SQLite
            # serializes this conditional UPDATE with other writers; a
            # concurrent promotion that changed updated_at makes rowcount zero
            # and the whole merge transaction is rolled back.
            generation_timestamp = get_shanghai_time()
            generation_update = await session.execute(
                update(AdjustmentFactorSeriesStatusDB)
                .where(
                    AdjustmentFactorSeriesStatusDB.series_version
                    == target_series_version,
                    AdjustmentFactorSeriesStatusDB.status == "promoted",
                    AdjustmentFactorSeriesStatusDB.promotion_eligible.is_(True),
                    AdjustmentFactorSeriesStatusDB.updated_at
                    == target_generation,
                )
                .values(updated_at=generation_timestamp)
            )
            if generation_update.rowcount != 1:
                raise RuntimeError(
                    "canonical target generation changed before incremental merge"
                )
            target_status.updated_at = generation_timestamp

            staging_rows = (await session.execute(
                select(AdjustmentFactorCanonicalDB).where(
                    AdjustmentFactorCanonicalDB.series_version
                    == staging_series_version
                )
            )).scalars().all()
            staging_decision_models = (await session.execute(
                select(AdjustmentFactorDecisionDB).where(
                    AdjustmentFactorDecisionDB.series_version
                    == staging_series_version
                )
            )).scalars().all()
            await session.execute(delete(AdjustmentFactorCanonicalDB).where(
                AdjustmentFactorCanonicalDB.series_version
                == target_series_version,
                AdjustmentFactorCanonicalDB.instrument_id.in_(expected_ids),
            ))
            await session.execute(delete(
                AdjustmentFactorInstrumentStatusDB
            ).where(
                AdjustmentFactorInstrumentStatusDB.series_version
                == target_series_version,
                AdjustmentFactorInstrumentStatusDB.instrument_id.in_(
                    expected_ids
                ),
            ))
            await session.execute(delete(AdjustmentFactorDecisionDB).where(
                AdjustmentFactorDecisionDB.series_version
                == target_series_version,
                AdjustmentFactorDecisionDB.instrument_id.in_(expected_ids),
            ))
            for row in staging_rows:
                session.add(AdjustmentFactorCanonicalDB(
                    instrument_id=row.instrument_id,
                    ex_date=row.ex_date,
                    series_version=target_series_version,
                    factor=row.factor,
                    cumulative_factor=row.cumulative_factor,
                    selected_source=row.selected_source,
                    source_profile=row.source_profile,
                    quality_status=row.quality_status,
                    evidence_count=row.evidence_count,
                ))
            for row in state["status_models"]:
                session.add(AdjustmentFactorInstrumentStatusDB(
                    instrument_id=row.instrument_id,
                    series_version=target_series_version,
                    source=row.source,
                    coverage_status=row.coverage_status,
                    event_count=row.event_count,
                    start_date=row.start_date,
                    end_date=row.end_date,
                    ingestion_run_id=row.ingestion_run_id,
                ))
            for row in staging_decision_models:
                session.add(AdjustmentFactorDecisionDB(
                    series_version=target_series_version,
                    instrument_id=row.instrument_id,
                    segment_id=row.segment_id,
                    start_date=row.start_date,
                    end_date=row.end_date,
                    selected_source=row.selected_source,
                    confidence=row.confidence,
                    reason=row.reason,
                    reset_at_start=row.reset_at_start,
                    decision_json=row.decision_json,
                ))
            await session.flush()

            staging_report = dict(state["report"])
            merged_decision_models = (await session.execute(
                select(AdjustmentFactorDecisionDB).where(
                    AdjustmentFactorDecisionDB.series_version
                    == target_series_version
                )
            )).scalars().all()
            merged_decisions = [
                self._get_canonical_repo()._adjustment_factor_decision_dict(row)
                for row in merged_decision_models
            ]
            row_count = int(await session.scalar(
                select(func.count()).select_from(
                    AdjustmentFactorCanonicalDB
                ).where(
                    AdjustmentFactorCanonicalDB.series_version
                    == target_series_version
                )
            ) or 0)
            instrument_count = int(await session.scalar(
                select(func.count()).select_from(
                    AdjustmentFactorInstrumentStatusDB
                ).where(
                    AdjustmentFactorInstrumentStatusDB.series_version
                    == target_series_version
                )
            ) or 0)
            merged_status_models = (await session.execute(
                select(AdjustmentFactorInstrumentStatusDB).where(
                    AdjustmentFactorInstrumentStatusDB.series_version
                    == target_series_version
                )
            )).scalars().all()
            merged_status_rows = [{
                "instrument_id": row.instrument_id,
                "coverage_status": row.coverage_status,
                "event_count": row.event_count,
            } for row in merged_status_models]
            from data_sources.a_share_canonical_operations import (
                compact_canonical_report,
                summarize_canonical_decisions,
            )
            merged_summary = summarize_canonical_decisions(
                merged_decisions,
                instrument_statuses=merged_status_rows,
            )
            incremental_updates = list(
                target_report.get("incremental_updates") or []
            )[-19:]
            incremental_updates.append({
                "staging_series_version": staging_series_version,
                "updated_at": get_shanghai_time().isoformat(),
                "instrument_count": len(expected_ids),
                "canonical_rows": len(staging_rows),
            })
            updated_report = {
                **target_report,
                **merged_summary,
                "status": "promoted",
                "promotion_eligible": True,
                "row_count": row_count,
                "instrument_count": instrument_count,
                "end_date": max(
                    str(target_report.get("end_date") or ""),
                    str(staging_report.get("end_date") or ""),
                ),
                "incremental_updates": incremental_updates,
            }
            values = self._get_canonical_repo()._adjustment_factor_series_status_values(
                compact_canonical_report(updated_report)
            )
            values["row_count"] = row_count
            values["instrument_count"] = instrument_count
            for key, value in values.items():
                setattr(target_status, key, value)
            target_status.updated_at = get_shanghai_time()
            await session.commit()
            return {
                "canonical_rows": len(staging_rows),
                "instrument_statuses": len(state["status_models"]),
                "target_row_count": row_count,
                "target_instrument_count": instrument_count,
            }
