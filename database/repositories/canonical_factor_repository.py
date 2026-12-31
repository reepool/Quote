"""Canonical adjustment-factor, series-status, decision, and instrument-status repository."""

from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence

import pandas as pd
from sqlalchemy import delete, func
from sqlalchemy.future import select

from utils import config_manager as default_config_manager
from utils import db_logger as default_db_logger
from utils.date_utils import get_shanghai_time

from ..connection import db_manager as default_db_manager
from ..models import (
    AdjustmentFactorCanonicalDB,
    AdjustmentFactorDecisionDB,
    AdjustmentFactorInstrumentStatusDB,
    AdjustmentFactorObservationDB,
    AdjustmentFactorSeriesStatusDB,
)


class CanonicalFactorRepository:
    """Repository for canonical adjustment factors, decisions, and series metadata."""

    _OFFICIAL_REFERENCE_PRICE_FACTOR_BASIS_NOTE = (
        "交易所非对称重整/特殊事项除权参考价调整（调整前参考价/调整后开盘参考价），"
        "用于对齐外部行情软件K线与复牌涨跌幅基准；原股东未获配股份或现金，"
        "量化回测如需原股东真实持仓收益率请按 1.0 处理"
        "（可调用 AdjustmentEngine.to_original_shareholder_return_factors "
        "或传入 exclude_reference_price_adjustments=True）。"
    )

    def __init__(
        self,
        db: Any = None,
        session_provider: Any = None,
        sync_session_provider: Any = None,
        db_logger: Any = None,
        config_manager: Any = None,
        promotion_repo: Any = None,
    ) -> None:
        self.db = db if db is not None else default_db_manager
        self._session_provider = session_provider
        self._sync_session_provider = sync_session_provider
        self.db_logger = db_logger if db_logger is not None else default_db_logger
        self.config_manager = (
            config_manager if config_manager is not None else default_config_manager
        )
        self._promotion_repo = promotion_repo

    def set_promotion_repo(self, promotion_repo: Any) -> None:
        self._promotion_repo = promotion_repo

    def _get_promotion_repo(self) -> Any:
        if self._promotion_repo is None:
            from .canonical_factor_promotion_repository import (
                CanonicalFactorPromotionRepository,
            )

            self._promotion_repo = CanonicalFactorPromotionRepository(
                db=self.db,
                session_provider=self.get_async_session,
                sync_session_provider=self._sync_session_provider,
                db_logger=self.db_logger,
                config_manager=self.config_manager,
                canonical_repo=self,
            )
        return self._promotion_repo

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
    def _coerce_datetime(value: Any) -> Optional[datetime]:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.replace(tzinfo=None)
        if isinstance(value, date):
            return datetime(value.year, value.month, value.day)
        parsed = pd.to_datetime(value, errors="coerce")
        if pd.isna(parsed):
            return None
        if hasattr(parsed, "to_pydatetime"):
            parsed = parsed.to_pydatetime()
        return parsed.replace(tzinfo=None) if isinstance(parsed, datetime) else None

    async def replace_canonical_adjustment_factors(
        self,
        rows: List[Dict[str, Any]],
        *,
        series_version: str,
        instrument_ids: Optional[List[str]] = None,
    ) -> int:
        """Replace canonical rows for affected instruments and one version."""
        affected = sorted(set(instrument_ids or [str(row.get("instrument_id")) for row in rows]))
        if not affected:
            return 0
        async with self.get_async_session() as session:
            await session.execute(delete(AdjustmentFactorCanonicalDB).where(
                AdjustmentFactorCanonicalDB.series_version == series_version,
                AdjustmentFactorCanonicalDB.instrument_id.in_(affected),
            ))
            saved = 0
            for row in rows:
                ex_date = self._coerce_datetime(row.get("ex_date"))
                factor = row.get("factor")
                cumulative = row.get("cumulative_factor")
                if ex_date is None or factor is None or cumulative is None:
                    continue
                session.add(AdjustmentFactorCanonicalDB(
                    instrument_id=str(row.get("instrument_id")),
                    ex_date=ex_date,
                    series_version=series_version,
                    factor=float(factor),
                    cumulative_factor=float(cumulative),
                    selected_source=str(row.get("selected_source") or "unknown"),
                    source_profile=str(row.get("source_profile") or "default"),
                    quality_status=str(row.get("quality_status") or "unvalidated"),
                    evidence_count=int(row.get("evidence_count") or 1),
                ))
                saved += 1
            await session.commit()
            return saved

    @staticmethod
    async def _load_cninfo_reference_price_keys(
        session: Any,
        rows: List[Any],
    ) -> Dict[tuple[str, date, str], Optional[float]]:
        """Map exact (instrument_id, ex_date, source_profile) CNInfo reference-price rows to observed factor."""
        cninfo_rows = [
            row
            for row in rows
            if str(getattr(row, "selected_source", "") or "").strip().lower()
            == "cninfo"
            and getattr(row, "instrument_id", None)
        ]
        candidate_instruments = sorted({
            str(row.instrument_id)
            for row in cninfo_rows
        })
        if not candidate_instruments:
            return {}
        candidate_profiles = sorted({
            str(getattr(row, "source_profile", "") or "").strip()
            for row in cninfo_rows
            if str(getattr(row, "source_profile", "") or "").strip()
        }) or ["cninfo_event_derived_v1"]
        matched_factors: Dict[tuple[str, date, str], Optional[float]] = {}
        for offset in range(0, len(candidate_instruments), 200):
            chunk = candidate_instruments[offset: offset + 200]
            obs_rows = (await session.execute(
                select(
                    AdjustmentFactorObservationDB.instrument_id,
                    AdjustmentFactorObservationDB.ex_date,
                    AdjustmentFactorObservationDB.source_profile,
                    AdjustmentFactorObservationDB.normalized_factor,
                    AdjustmentFactorObservationDB.provider_factor,
                    AdjustmentFactorObservationDB.raw_payload_json,
                ).where(
                    AdjustmentFactorObservationDB.source == "cninfo",
                    AdjustmentFactorObservationDB.source_profile.in_(
                        candidate_profiles
                    ),
                    AdjustmentFactorObservationDB.instrument_id.in_(chunk),
                    AdjustmentFactorObservationDB.raw_payload_json.like(
                        "%official_reference_price%"
                    ),
                )
            )).all()
            for (
                inst_id,
                ex_dt,
                source_profile,
                normalized_factor,
                provider_factor,
                raw_payload,
            ) in obs_rows:
                if not inst_id or ex_dt is None or not raw_payload:
                    continue
                try:
                    payload = json.loads(raw_payload)
                except (TypeError, ValueError):
                    continue
                if (
                    isinstance(payload, dict)
                    and str(payload.get("factor_basis") or "").strip().lower()
                    == "official_reference_price"
                ):
                    ex_day = (
                        ex_dt.date() if isinstance(ex_dt, datetime) else ex_dt
                    )
                    obs_factor_raw = (
                        normalized_factor
                        if normalized_factor is not None
                        else provider_factor
                    )
                    obs_factor = (
                        float(obs_factor_raw)
                        if obs_factor_raw is not None
                        else None
                    )
                    matched_factors[(
                        str(inst_id),
                        ex_day,
                        str(source_profile or "").strip(),
                    )] = obs_factor
        return matched_factors

    @staticmethod
    def _is_cninfo_reference_price_row(
        row: Any,
        ref_price_factors: Dict[tuple[str, date, str], Optional[float]],
    ) -> bool:
        if not ref_price_factors:
            return False
        if str(getattr(row, "selected_source", "") or "").strip().lower() != "cninfo":
            return False
        ex_day = (
            row.ex_date.date()
            if isinstance(row.ex_date, datetime)
            else row.ex_date
        )
        profile = str(getattr(row, "source_profile", "") or "").strip()
        key = (str(row.instrument_id), ex_day, profile)
        if key not in ref_price_factors:
            return False
        obs_factor = ref_price_factors[key]
        if obs_factor is None:
            return False
        row_factor = getattr(row, "factor", None)
        if row_factor is None:
            return False
        try:
            return math.isclose(
                float(row_factor),
                float(obs_factor),
                rel_tol=1e-5,
                abs_tol=1e-6,
            )
        except (TypeError, ValueError):
            return False

    async def get_canonical_adjustment_factors(
        self,
        instrument_id: str,
        series_version: str,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
    ) -> List[Dict[str, Any]]:
        async with self.get_async_session() as session:
            stmt = select(AdjustmentFactorCanonicalDB).where(
                AdjustmentFactorCanonicalDB.instrument_id == instrument_id,
                AdjustmentFactorCanonicalDB.series_version == series_version,
            )
            if start_date:
                stmt = stmt.where(AdjustmentFactorCanonicalDB.ex_date >= start_date)
            if end_date:
                stmt = stmt.where(AdjustmentFactorCanonicalDB.ex_date <= end_date)
            rows = (await session.execute(
                stmt.order_by(AdjustmentFactorCanonicalDB.ex_date)
            )).scalars().all()
            ref_price_keys = await self._load_cninfo_reference_price_keys(
                session, rows
            )
            items = []
            for row in rows:
                is_ref_price = self._is_cninfo_reference_price_row(
                    row, ref_price_keys
                )
                items.append({
                    "instrument_id": row.instrument_id,
                    "ex_date": row.ex_date,
                    "factor": row.factor,
                    "cumulative_factor": row.cumulative_factor,
                    "source": row.selected_source,
                    "source_profile": row.source_profile,
                    "quality_status": row.quality_status,
                    "series_version": row.series_version,
                    "factor_basis": (
                        "official_reference_price"
                        if is_ref_price
                        else "standard"
                    ),
                    "factor_basis_note": (
                        self._OFFICIAL_REFERENCE_PRICE_FACTOR_BASIS_NOTE
                        if is_ref_price
                        else None
                    ),
                })
            return items

    async def get_canonical_adjustment_factor_page(
        self,
        *,
        series_version: str,
        instrument_id: Optional[str] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        async with self.get_async_session() as session:
            filters = [AdjustmentFactorCanonicalDB.series_version == series_version]
            if instrument_id:
                filters.append(AdjustmentFactorCanonicalDB.instrument_id == instrument_id)
            if start_date:
                filters.append(
                    AdjustmentFactorCanonicalDB.ex_date >= self._coerce_datetime(start_date)
                )
            if end_date:
                filters.append(
                    AdjustmentFactorCanonicalDB.ex_date
                    < self._coerce_datetime(end_date + timedelta(days=1))
                )
            total = await session.scalar(
                select(func.count()).select_from(AdjustmentFactorCanonicalDB).where(*filters)
            )
            rows = (await session.execute(
                select(AdjustmentFactorCanonicalDB).where(*filters)
                .order_by(AdjustmentFactorCanonicalDB.instrument_id, AdjustmentFactorCanonicalDB.ex_date)
                .offset(offset).limit(limit)
            )).scalars().all()
            ref_price_keys = await self._load_cninfo_reference_price_keys(
                session, rows
            )
            items = []
            for row in rows:
                is_ref_price = self._is_cninfo_reference_price_row(
                    row, ref_price_keys
                )
                items.append({
                    "instrument_id": row.instrument_id, "ex_date": row.ex_date,
                    "factor": row.factor, "cumulative_factor": row.cumulative_factor,
                    "series_version": row.series_version, "selected_source": row.selected_source,
                    "source_profile": row.source_profile, "quality_status": row.quality_status,
                    "evidence_count": row.evidence_count,
                    "factor_basis": (
                        "official_reference_price"
                        if is_ref_price
                        else "standard"
                    ),
                    "factor_basis_note": (
                        self._OFFICIAL_REFERENCE_PRICE_FACTOR_BASIS_NOTE
                        if is_ref_price
                        else None
                    ),
                })
            return {
                "total": int(total or 0), "limit": limit, "offset": offset,
                "returned": len(items), "has_more": offset + len(items) < int(total or 0),
                "items": items,
            }

    async def upsert_adjustment_factor_series_status(
        self,
        series_version: str,
        report: Dict[str, Any],
    ) -> None:
        from data_sources.a_share_canonical_operations import (
            compact_canonical_report,
            extract_canonical_report_decisions,
        )

        async with self.get_async_session() as session:
            existing = await session.get(AdjustmentFactorSeriesStatusDB, series_version)
            candidate = report.get("candidate")
            has_decision_collection = (
                "decisions" in report
                or (
                    isinstance(candidate, Mapping)
                    and "decisions" in candidate
                )
            )
            if has_decision_collection:
                await self._replace_adjustment_factor_decisions_in_session(
                    session,
                    series_version=series_version,
                    decisions=extract_canonical_report_decisions(report),
                )
            values = self._adjustment_factor_series_status_values(
                compact_canonical_report(report)
            )
            if existing is None:
                session.add(AdjustmentFactorSeriesStatusDB(series_version=series_version, **values))
            else:
                for key, value in values.items():
                    setattr(existing, key, value)
                existing.updated_at = get_shanghai_time()
            await session.commit()

    @staticmethod
    def _adjustment_factor_decision_payload(
        series_version: str,
        decision: Mapping[str, Any],
    ) -> Dict[str, Any]:
        instrument_id = str(decision.get("instrument_id") or "").strip()
        segment_id = str(decision.get("segment_id") or "").strip()
        if not instrument_id or not segment_id:
            raise ValueError(
                "canonical decision requires instrument_id and segment_id"
            )
        return {
            "series_version": series_version,
            "instrument_id": instrument_id,
            "segment_id": segment_id,
            "start_date": CanonicalFactorRepository._coerce_datetime(
                decision.get("start_date")
            ),
            "end_date": CanonicalFactorRepository._coerce_datetime(
                decision.get("end_date")
            ),
            "selected_source": (
                str(decision.get("selected_source") or "").strip() or None
            ),
            "confidence": str(
                decision.get("confidence") or "unknown"
            ).strip(),
            "reason": str(decision.get("reason") or "").strip() or None,
            "reset_at_start": bool(decision.get("reset_at_start")),
            "decision_json": json.dumps(
                dict(decision), ensure_ascii=True, default=str, sort_keys=True
            ),
        }

    async def _replace_adjustment_factor_decisions_in_session(
        self,
        session: Any,
        *,
        series_version: str,
        decisions: Sequence[Mapping[str, Any]],
        instrument_ids: Optional[Sequence[str]] = None,
    ) -> int:
        filters = [
            AdjustmentFactorDecisionDB.series_version == series_version
        ]
        if instrument_ids is not None:
            affected = sorted({
                str(value or "").strip() for value in instrument_ids
                if str(value or "").strip()
            })
            if not affected:
                return 0
            filters.append(
                AdjustmentFactorDecisionDB.instrument_id.in_(affected)
            )
        await session.execute(
            delete(AdjustmentFactorDecisionDB).where(*filters)
        )
        saved = 0
        identities: set[tuple[str, str]] = set()
        for decision in decisions:
            payload = self._adjustment_factor_decision_payload(
                series_version, decision
            )
            identity = (payload["instrument_id"], payload["segment_id"])
            if identity in identities:
                raise ValueError(
                    f"duplicate canonical decision identity: {identity}"
                )
            identities.add(identity)
            session.add(AdjustmentFactorDecisionDB(**payload))
            saved += 1
        return saved

    async def replace_adjustment_factor_decisions(
        self,
        decisions: Sequence[Mapping[str, Any]],
        *,
        series_version: str,
        instrument_ids: Optional[Sequence[str]] = None,
    ) -> int:
        """Replace normalized decisions for a series or bounded instrument set."""

        async with self.get_async_session() as session:
            saved = await self._replace_adjustment_factor_decisions_in_session(
                session,
                series_version=series_version,
                decisions=decisions,
                instrument_ids=instrument_ids,
            )
            await session.commit()
            return saved

    def _adjustment_factor_series_status_values(
        self,
        report: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Build one normalized persistence payload for series quality status."""
        return {
            "status": str(report.get("status") or "built"),
            "source_priority_json": json.dumps(
                report.get("source_priority") or [], ensure_ascii=True
            ),
            "start_date": self._coerce_datetime(report.get("start_date")),
            "end_date": self._coerce_datetime(report.get("end_date")),
            "instrument_count": int(report.get("instrument_count") or 0),
            "row_count": int(report.get("row_count") or 0),
            "coverage_ratio": float(report.get("coverage_ratio") or 0.0),
            "conflict_count": int(report.get("conflict_count") or 0),
            "max_cumulative_error_pct": report.get("max_cumulative_error_pct"),
            "promotion_eligible": bool(report.get("promotion_eligible")),
            "report_json": json.dumps(
                report, ensure_ascii=True, default=str, sort_keys=True
            ),
        }

    async def get_adjustment_factor_series_status(self, series_version: str) -> Optional[Dict[str, Any]]:
        async with self.get_async_session() as session:
            row = await session.get(AdjustmentFactorSeriesStatusDB, series_version)
            if row is None:
                return None
            return json.loads(row.report_json or "{}") | {
                "series_version": row.series_version,
                "status": row.status,
                "promotion_eligible": bool(row.promotion_eligible),
            }

    async def get_adjustment_factor_series_status_light(
        self,
        series_version: str,
    ) -> Optional[Dict[str, Any]]:
        """Return scalar series readiness without reading report_json."""

        async with self.get_async_session() as session:
            row = await session.get(AdjustmentFactorSeriesStatusDB, series_version)
            if row is None:
                return None
            return {
                "series_version": row.series_version,
                "status": row.status,
                "start_date": row.start_date,
                "end_date": row.end_date,
                "instrument_count": row.instrument_count,
                "row_count": row.row_count,
                "coverage_ratio": row.coverage_ratio,
                "conflict_count": row.conflict_count,
                "max_cumulative_error_pct": row.max_cumulative_error_pct,
                "promotion_eligible": bool(row.promotion_eligible),
                "created_at": row.created_at,
                "updated_at": row.updated_at,
            }

    async def get_adjustment_factor_series_quality(
        self,
        series_version: str,
    ) -> Optional[Dict[str, Any]]:
        """Return the bounded persisted quality report for an operator query."""

        async with self.get_async_session() as session:
            row = await session.get(AdjustmentFactorSeriesStatusDB, series_version)
            if row is None:
                return None
            try:
                report = json.loads(row.report_json or "{}")
            except json.JSONDecodeError:
                report = {"report_error": "invalid_json"}
            else:
                # Older series can still embed every source-selection decision.
                # Keep the operator endpoint bounded until explicit migration.
                from data_sources.a_share_canonical_operations import (
                    compact_canonical_report,
                )

                report = compact_canonical_report(report)
            return report | {
                "series_version": row.series_version,
                "status": row.status,
                "start_date": row.start_date,
                "end_date": row.end_date,
                "instrument_count": row.instrument_count,
                "row_count": row.row_count,
                "coverage_ratio": row.coverage_ratio,
                "conflict_count": row.conflict_count,
                "max_cumulative_error_pct": row.max_cumulative_error_pct,
                "promotion_eligible": bool(row.promotion_eligible),
                "created_at": row.created_at,
                "updated_at": row.updated_at,
            }

    async def list_adjustment_factor_series_versions(self) -> List[str]:
        """Return available canonical series versions without report payloads."""

        async with self.get_async_session() as session:
            rows = (await session.execute(
                select(AdjustmentFactorSeriesStatusDB.series_version).order_by(
                    AdjustmentFactorSeriesStatusDB.updated_at.desc(),
                    AdjustmentFactorSeriesStatusDB.series_version,
                )
            )).scalars().all()
            return [str(value) for value in rows]

    @staticmethod
    def _adjustment_factor_decision_dict(
        row: AdjustmentFactorDecisionDB,
    ) -> Dict[str, Any]:
        try:
            payload = json.loads(row.decision_json or "{}")
        except json.JSONDecodeError:
            payload = {}
        return payload | {
            "series_version": row.series_version,
            "instrument_id": row.instrument_id,
            "segment_id": row.segment_id,
            "start_date": row.start_date,
            "end_date": row.end_date,
            "selected_source": row.selected_source,
            "confidence": row.confidence,
            "reason": row.reason,
            "reset_at_start": bool(row.reset_at_start),
        }

    async def get_adjustment_factor_decisions(
        self,
        *,
        series_version: str,
        instrument_id: str,
    ) -> List[Dict[str, Any]]:
        """Return one instrument's decisions, including rollout compatibility."""

        async with self.get_async_session() as session:
            rows = (await session.execute(
                select(AdjustmentFactorDecisionDB).where(
                    AdjustmentFactorDecisionDB.series_version == series_version,
                    AdjustmentFactorDecisionDB.instrument_id == instrument_id,
                ).order_by(
                    AdjustmentFactorDecisionDB.start_date,
                    AdjustmentFactorDecisionDB.segment_id,
                )
            )).scalars().all()
            if rows:
                return [
                    self._adjustment_factor_decision_dict(row) for row in rows
                ]

            # During the one-time normalized-decision rollout, an existing
            # promoted series may still carry decisions only in report_json.
            # Keep reads available until the explicit migration compacts it.
            series_row = await session.get(
                AdjustmentFactorSeriesStatusDB,
                series_version,
            )
            if series_row is None:
                return []
            try:
                from data_sources.a_share_canonical_operations import (
                    extract_canonical_report_decisions,
                )

                report = json.loads(series_row.report_json or "{}")
                legacy_decisions = extract_canonical_report_decisions(report)
            except (json.JSONDecodeError, TypeError, ValueError) as exc:
                self.db_logger.warning(
                    "Failed to read legacy canonical decisions for %s: %s",
                    series_version,
                    exc,
                )
                return []
            return [
                {**decision, "series_version": series_version}
                for decision in legacy_decisions
                if str(decision.get("instrument_id") or "").strip()
                == instrument_id
            ]

    async def get_adjustment_factor_decision_page(
        self,
        *,
        series_version: str,
        instrument_id: Optional[str] = None,
        confidence: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return a bounded canonical decision page."""

        async with self.get_async_session() as session:
            filters = [
                AdjustmentFactorDecisionDB.series_version == series_version
            ]
            if instrument_id:
                filters.append(
                    AdjustmentFactorDecisionDB.instrument_id == instrument_id
                )
            if confidence:
                filters.append(
                    AdjustmentFactorDecisionDB.confidence == confidence
                )
            total = int(await session.scalar(
                select(func.count()).select_from(
                    AdjustmentFactorDecisionDB
                ).where(*filters)
            ) or 0)
            rows = (await session.execute(
                select(AdjustmentFactorDecisionDB).where(*filters).order_by(
                    AdjustmentFactorDecisionDB.instrument_id,
                    AdjustmentFactorDecisionDB.start_date,
                    AdjustmentFactorDecisionDB.segment_id,
                ).offset(offset).limit(limit)
            )).scalars().all()
            items = [self._adjustment_factor_decision_dict(row) for row in rows]
            if total == 0:
                series_row = await session.get(
                    AdjustmentFactorSeriesStatusDB,
                    series_version,
                )
                if series_row is not None:
                    try:
                        from data_sources.a_share_canonical_operations import (
                            extract_canonical_report_decisions,
                        )

                        report = json.loads(series_row.report_json or "{}")
                        legacy_items = extract_canonical_report_decisions(report)
                    except (json.JSONDecodeError, TypeError, ValueError) as exc:
                        self.db_logger.warning(
                            "Failed to page legacy canonical decisions for %s: %s",
                            series_version,
                            exc,
                        )
                        legacy_items = []
                    if instrument_id:
                        legacy_items = [
                            item for item in legacy_items
                            if str(item.get("instrument_id") or "").strip()
                            == instrument_id
                        ]
                    if confidence:
                        legacy_items = [
                            item for item in legacy_items
                            if str(item.get("confidence") or "").strip()
                            == confidence
                        ]
                    legacy_items.sort(key=lambda item: (
                        str(item.get("instrument_id") or ""),
                        str(item.get("start_date") or ""),
                        str(item.get("segment_id") or ""),
                    ))
                    total = len(legacy_items)
                    items = [
                        {**item, "series_version": series_version}
                        for item in legacy_items[offset:offset + limit]
                    ]
            return {
                "total": total,
                "limit": limit,
                "offset": offset,
                "returned": len(items),
                "has_more": offset + len(items) < total,
                "items": items,
            }

    async def migrate_adjustment_factor_series_decisions(
        self,
        *,
        series_versions: Sequence[str],
        dry_run: bool = True,
        confirm: bool = False,
    ) -> Dict[str, Any]:
        """Normalize legacy report decisions and compact reports atomically."""

        from data_sources.a_share_canonical_operations import (
            compact_canonical_report,
            extract_canonical_report_decisions,
        )

        normalized_versions = sorted({
            str(value or "").strip() for value in series_versions
            if str(value or "").strip()
        })
        result: Dict[str, Any] = {
            "status": "dry_run" if dry_run else "success",
            "dry_run": bool(dry_run),
            "confirmed": bool(confirm),
            "versions": [],
            "migrated_decisions": 0,
            "compacted_reports": 0,
            "refreshed_summaries": 0,
        }
        if not dry_run and not confirm:
            raise ValueError("decision migration apply requires confirm=true")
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
                try:
                    report = json.loads(row.report_json or "{}")
                except json.JSONDecodeError as exc:
                    raise RuntimeError(
                        f"invalid series report JSON for {series_version}"
                    ) from exc
                decisions = extract_canonical_report_decisions(report)
                existing_count = int(await session.scalar(
                    select(func.count()).select_from(
                        AdjustmentFactorDecisionDB
                    ).where(
                        AdjustmentFactorDecisionDB.series_version
                        == series_version
                    )
                ) or 0)
                action = "already_compact"
                if decisions:
                    identities = {
                        (
                            str(item.get("instrument_id") or "").strip(),
                            str(item.get("segment_id") or "").strip(),
                        )
                        for item in decisions
                    }
                    if (
                        any(not instrument_id or not segment_id for instrument_id, segment_id in identities)
                        or len(identities) != len(decisions)
                    ):
                        raise RuntimeError(
                            f"decision identity validation failed for {series_version}"
                        )
                    action = "migrate"
                    if not dry_run:
                        saved = await self._replace_adjustment_factor_decisions_in_session(
                            session,
                            series_version=series_version,
                            decisions=decisions,
                        )
                        await session.flush()
                        persisted_count = int(await session.scalar(
                            select(func.count()).select_from(
                                AdjustmentFactorDecisionDB
                            ).where(
                                AdjustmentFactorDecisionDB.series_version
                                == series_version
                            )
                        ) or 0)
                        if saved != len(decisions) or persisted_count != len(decisions):
                            raise RuntimeError(
                                f"decision count validation failed for {series_version}"
                            )
                        persisted_identities = set((await session.execute(
                            select(
                                AdjustmentFactorDecisionDB.instrument_id,
                                AdjustmentFactorDecisionDB.segment_id,
                            ).where(
                                AdjustmentFactorDecisionDB.series_version
                                == series_version
                            )
                        )).all())
                        if persisted_identities != identities:
                            raise RuntimeError(
                                f"decision identity verification failed for {series_version}"
                            )
                        persisted_payloads = {
                            (instrument_id, segment_id): payload
                            for instrument_id, segment_id, payload
                            in (await session.execute(select(
                                AdjustmentFactorDecisionDB.instrument_id,
                                AdjustmentFactorDecisionDB.segment_id,
                                AdjustmentFactorDecisionDB.decision_json,
                            ).where(
                                AdjustmentFactorDecisionDB.series_version
                                == series_version
                            ))).all()
                        }
                        expected_payloads = {
                            (
                                str(item.get("instrument_id") or "").strip(),
                                str(item.get("segment_id") or "").strip(),
                            ): json.dumps(
                                dict(item),
                                ensure_ascii=True,
                                default=str,
                                sort_keys=True,
                            )
                            for item in decisions
                        }
                        if persisted_payloads != expected_payloads:
                            raise RuntimeError(
                                f"decision payload verification failed for {series_version}"
                            )
                        result["migrated_decisions"] += saved
                else:
                    expected_count = report.get("decision_count")
                    if (
                        expected_count is not None
                        and int(expected_count) != existing_count
                    ):
                        raise RuntimeError(
                            "compacted decision count validation failed for "
                            f"{series_version}: report={int(expected_count)}, "
                            f"persisted={existing_count}"
                        )
                    if compact_canonical_report(report) != report:
                        action = "recompact"
                summary_refresh = await self._get_promotion_repo()._refresh_adjustment_factor_series_summary_in_session(
                    session,
                    series_row=row,
                    decision_rows=decisions or None,
                    apply=not dry_run,
                )
                if not dry_run:
                    result["compacted_reports"] += 1
                    result["refreshed_summaries"] += 1
                result["versions"].append({
                    "series_version": series_version,
                    "status": action,
                    "report_decisions": len(decisions),
                    "existing_decisions": existing_count,
                    "report_bytes": len((row.report_json or "").encode("utf-8")),
                    "summary_refresh": summary_refresh,
                })
            if dry_run:
                await session.rollback()
            else:
                await session.commit()
        if any(
            item.get("status") == "missing"
            for item in result["versions"]
        ):
            result["status"] = "partial"
        return result

    async def replace_adjustment_factor_instrument_statuses(
        self,
        rows: List[Dict[str, Any]],
        *,
        series_version: str,
        instrument_ids: Optional[List[str]] = None,
    ) -> int:
        """Replace per-instrument completeness states for one series version."""
        affected = sorted(set(
            instrument_ids or [str(row.get("instrument_id") or "") for row in rows]
        ) - {""})
        if not affected:
            return 0
        async with self.get_async_session() as session:
            await session.execute(delete(AdjustmentFactorInstrumentStatusDB).where(
                AdjustmentFactorInstrumentStatusDB.series_version == series_version,
                AdjustmentFactorInstrumentStatusDB.instrument_id.in_(affected),
            ))
            saved = 0
            for row in rows:
                instrument_id = str(row.get("instrument_id") or "").strip()
                coverage_status = str(row.get("coverage_status") or "").strip()
                if not instrument_id or not coverage_status:
                    continue
                session.add(AdjustmentFactorInstrumentStatusDB(
                    instrument_id=instrument_id,
                    series_version=series_version,
                    source=str(row.get("source") or "unknown"),
                    coverage_status=coverage_status,
                    event_count=int(row.get("event_count") or 0),
                    start_date=self._coerce_datetime(row.get("start_date")),
                    end_date=self._coerce_datetime(row.get("end_date")),
                    ingestion_run_id=row.get("ingestion_run_id"),
                ))
                saved += 1
            await session.commit()
            return saved

    async def get_adjustment_factor_instrument_status(
        self,
        instrument_id: str,
        series_version: str,
    ) -> Optional[Dict[str, Any]]:
        """Return canonical completeness for one instrument and version."""
        async with self.get_async_session() as session:
            row = (await session.execute(
                select(AdjustmentFactorInstrumentStatusDB).where(
                    AdjustmentFactorInstrumentStatusDB.instrument_id == instrument_id,
                    AdjustmentFactorInstrumentStatusDB.series_version == series_version,
                )
            )).scalar_one_or_none()
            if row is None:
                return None
            return {
                "instrument_id": row.instrument_id,
                "series_version": row.series_version,
                "source": row.source,
                "coverage_status": row.coverage_status,
                "event_count": row.event_count,
                "start_date": row.start_date,
                "end_date": row.end_date,
                "ingestion_run_id": row.ingestion_run_id,
            }

    async def list_adjustment_factor_instrument_statuses(
        self,
        *,
        series_version: str,
        instrument_ids: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """Return bounded per-instrument coverage states for one series."""

        async with self.get_async_session() as session:
            stmt = select(AdjustmentFactorInstrumentStatusDB).where(
                AdjustmentFactorInstrumentStatusDB.series_version
                == series_version
            )
            if instrument_ids:
                stmt = stmt.where(
                    AdjustmentFactorInstrumentStatusDB.instrument_id.in_(
                        instrument_ids
                    )
                )
            rows = (await session.execute(
                stmt.order_by(
                    AdjustmentFactorInstrumentStatusDB.instrument_id
                )
            )).scalars().all()
            return [{
                "instrument_id": row.instrument_id,
                "series_version": row.series_version,
                "source": row.source,
                "coverage_status": row.coverage_status,
                "event_count": row.event_count,
                "start_date": row.start_date,
                "end_date": row.end_date,
                "ingestion_run_id": row.ingestion_run_id,
            } for row in rows]
