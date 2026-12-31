"""Adjustment-factor and corporate-action observation quote repository."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Union

import pandas as pd
from sqlalchemy import and_, delete, func, or_, text, tuple_
from sqlalchemy.future import select

from utils import config_manager as default_config_manager
from utils import db_logger as default_db_logger
from utils.date_utils import get_shanghai_time

from ..connection import db_manager as default_db_manager
from ..models import (
    AdjustmentFactorInstrumentStatusDB,
    AdjustmentFactorObservationDB,
    CorporateActionInstrumentStatusDB,
    CorporateActionObservationDB,
)


class FactorObservationRepository:
    """Repository for adjustment-factor and corporate-action observation rows."""

    def __init__(
        self,
        db: Any = None,
        session_provider: Any = None,
        sync_session_provider: Any = None,
        db_logger: Any = None,
        config_manager: Any = None,
    ) -> None:
        self.db = db if db is not None else default_db_manager
        self._session_provider = session_provider
        self._sync_session_provider = sync_session_provider
        self.db_logger = db_logger if db_logger is not None else default_db_logger
        self.config_manager = (
            config_manager if config_manager is not None else default_config_manager
        )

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

    async def save_adjustment_factor_observations(
        self,
        observations: List[Dict[str, Any]],
        *,
        ingestion_run_id: Optional[str] = None,
    ) -> Dict[str, int]:
        """Upsert source-isolated factor observations."""
        stats = {"inserted": 0, "changed": 0, "unchanged": 0, "failed": 0}
        if not observations:
            return stats
        try:
            async with self.get_async_session() as session:
                for item in observations:
                    try:
                        instrument_id = str(item.get("instrument_id") or "").strip()
                        ex_date = self._coerce_datetime(item.get("ex_date"))
                        source = str(item.get("source") or "unknown").strip().lower()
                        source_profile = str(item.get("source_profile") or "default")
                        if not instrument_id or ex_date is None:
                            stats["failed"] += 1
                            continue
                        result = await session.execute(select(AdjustmentFactorObservationDB).where(
                            AdjustmentFactorObservationDB.instrument_id == instrument_id,
                            AdjustmentFactorObservationDB.ex_date == ex_date,
                            AdjustmentFactorObservationDB.source == source,
                            AdjustmentFactorObservationDB.source_profile == source_profile,
                        ))
                        existing = result.scalar_one_or_none()
                        values = {
                            "provider_factor": item.get("provider_factor"),
                            "provider_cumulative_factor": item.get("provider_cumulative_factor"),
                            "normalized_factor": item.get("normalized_factor"),
                            "normalization_version": str(item.get("normalization_version") or "event_ratio_v1"),
                            "quality_status": str(item.get("quality_status") or "unvalidated"),
                            "ingestion_run_id": ingestion_run_id or item.get("ingestion_run_id"),
                            "raw_payload_json": json.dumps(
                                item.get("raw_payload") or {}, ensure_ascii=True, default=str, sort_keys=True
                            ),
                        }
                        if existing is None:
                            session.add(AdjustmentFactorObservationDB(
                                instrument_id=instrument_id,
                                ex_date=ex_date,
                                source=source,
                                source_profile=source_profile,
                                **values,
                            ))
                            stats["inserted"] += 1
                            continue
                        changed = any(getattr(existing, key) != value for key, value in values.items())
                        if not changed:
                            stats["unchanged"] += 1
                            continue
                        for key, value in values.items():
                            setattr(existing, key, value)
                        existing.updated_at = get_shanghai_time()
                        stats["changed"] += 1
                    except Exception as row_error:
                        stats["failed"] += 1
                        self.db_logger.warning("Failed to save factor observation: %s", row_error)
                await session.commit()
            return stats
        except Exception as exc:
            self.db_logger.error("Failed to save factor observations: %s", exc)
            stats["failed"] = max(stats["failed"], len(observations))
            return stats

    async def save_adjustment_factor_provider_snapshot(
        self,
        observations: List[Dict[str, Any]],
        *,
        instrument_id: str,
        source: str,
        source_profile: str,
        status_source: str,
        series_version: str,
        coverage_status: str,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        ingestion_run_id: str,
    ) -> Dict[str, int]:
        """Atomically persist one provider path and its coverage snapshot."""

        normalized_instrument = str(instrument_id or "").strip()
        normalized_source = str(source or "").strip().lower()
        normalized_profile = str(source_profile or "").strip()
        normalized_status_source = str(status_source or "").strip()
        normalized_series = str(series_version or "").strip()
        normalized_coverage = str(coverage_status or "").strip()
        normalized_run_id = str(ingestion_run_id or "").strip()
        normalized_start = self._coerce_datetime(start_date)
        normalized_end = self._coerce_datetime(end_date)
        if not all((
            normalized_instrument,
            normalized_source,
            normalized_profile,
            normalized_status_source,
            normalized_series,
            normalized_coverage,
            normalized_run_id,
        )):
            raise ValueError("provider snapshot identity fields must be non-empty")
        if normalized_start is None or normalized_end is None:
            raise ValueError("provider snapshot coverage dates are required")
        if normalized_end < normalized_start:
            raise ValueError("provider snapshot end_date precedes start_date")

        prepared: List[Dict[str, Any]] = []
        for item in observations:
            row_instrument = str(item.get("instrument_id") or "").strip()
            row_source = str(item.get("source") or "").strip().lower()
            row_profile = str(item.get("source_profile") or "").strip()
            ex_date = self._coerce_datetime(item.get("ex_date"))
            if (
                row_instrument != normalized_instrument
                or row_source != normalized_source
                or row_profile != normalized_profile
                or ex_date is None
            ):
                raise ValueError(
                    "provider snapshot observation identity does not match "
                    f"{normalized_instrument}/{normalized_source}/"
                    f"{normalized_profile}"
                )
            prepared.append({
                "item": item,
                "ex_date": ex_date,
            })

        stats = {
            "inserted": 0,
            "changed": 0,
            "unchanged": 0,
            "failed": 0,
            "status_saved": 0,
        }
        async with self.get_async_session() as session:
            try:
                for prepared_row in prepared:
                    item = prepared_row["item"]
                    ex_date = prepared_row["ex_date"]
                    existing = (await session.execute(
                        select(AdjustmentFactorObservationDB).where(
                            AdjustmentFactorObservationDB.instrument_id
                            == normalized_instrument,
                            AdjustmentFactorObservationDB.ex_date == ex_date,
                            AdjustmentFactorObservationDB.source
                            == normalized_source,
                            AdjustmentFactorObservationDB.source_profile
                            == normalized_profile,
                        )
                    )).scalar_one_or_none()
                    values = {
                        "provider_factor": item.get("provider_factor"),
                        "provider_cumulative_factor": item.get(
                            "provider_cumulative_factor"
                        ),
                        "normalized_factor": item.get("normalized_factor"),
                        "normalization_version": str(
                            item.get("normalization_version")
                            or "event_ratio_v1"
                        ),
                        "quality_status": str(
                            item.get("quality_status") or "unvalidated"
                        ),
                        "ingestion_run_id": normalized_run_id,
                        "raw_payload_json": json.dumps(
                            item.get("raw_payload") or {},
                            ensure_ascii=True,
                            default=str,
                            sort_keys=True,
                        ),
                    }
                    if existing is None:
                        session.add(AdjustmentFactorObservationDB(
                            instrument_id=normalized_instrument,
                            ex_date=ex_date,
                            source=normalized_source,
                            source_profile=normalized_profile,
                            **values,
                        ))
                        stats["inserted"] += 1
                    elif any(
                        getattr(existing, key) != value
                        for key, value in values.items()
                    ):
                        for key, value in values.items():
                            setattr(existing, key, value)
                        existing.updated_at = get_shanghai_time()
                        stats["changed"] += 1
                    else:
                        stats["unchanged"] += 1

                await session.execute(
                    delete(AdjustmentFactorInstrumentStatusDB).where(
                        AdjustmentFactorInstrumentStatusDB.series_version
                        == normalized_series,
                        AdjustmentFactorInstrumentStatusDB.instrument_id
                        == normalized_instrument,
                    )
                )
                session.add(AdjustmentFactorInstrumentStatusDB(
                    instrument_id=normalized_instrument,
                    series_version=normalized_series,
                    source=normalized_status_source,
                    coverage_status=normalized_coverage,
                    event_count=len(prepared),
                    start_date=normalized_start,
                    end_date=normalized_end,
                    ingestion_run_id=normalized_run_id,
                ))
                stats["status_saved"] = 1
                await session.commit()
            except Exception:
                await session.rollback()
                raise
        return stats

    async def replace_adjustment_factor_observations(
        self,
        observations: List[Dict[str, Any]],
        *,
        instrument_ids: List[str],
        source: str,
        source_profile: str,
        cleanup_source_event_keys: Optional[List[str]] = None,
        additional_keys: Optional[List[tuple[str, date]]] = None,
        ingestion_run_id: Optional[str] = None,
    ) -> Dict[str, int]:
        """Atomically replace emitted identities and explicitly superseded events."""
        affected = sorted({
            str(instrument_id).strip()
            for instrument_id in instrument_ids
            if str(instrument_id).strip()
        })
        normalized_source = str(source or "").strip().lower()
        normalized_profile = str(source_profile or "").strip()
        stats = {"deleted": 0, "inserted": 0, "failed": 0}
        if not affected or not normalized_source or not normalized_profile:
            return stats
        replacement_identity = {
            (str(instrument_id).strip(), self._coerce_datetime(ex_date))
            for instrument_id, ex_date in (additional_keys or [])
            if str(instrument_id).strip() in affected
            and self._coerce_datetime(ex_date) is not None
        }
        for item in observations:
            instrument_id = str(item.get("instrument_id") or "").strip()
            ex_date = self._coerce_datetime(item.get("ex_date"))
            if instrument_id in affected and ex_date is not None:
                replacement_identity.add((instrument_id, ex_date))
        cleanup_keys = sorted({
            str(value).strip()
            for value in (cleanup_source_event_keys or [])
            if str(value).strip()
        })
        scope = and_(
            AdjustmentFactorObservationDB.instrument_id.in_(affected),
            AdjustmentFactorObservationDB.source == normalized_source,
            AdjustmentFactorObservationDB.source_profile == normalized_profile,
        )
        cleanup_conditions = []
        if replacement_identity:
            cleanup_conditions.append(
                tuple_(
                    AdjustmentFactorObservationDB.instrument_id,
                    AdjustmentFactorObservationDB.ex_date,
                ).in_(sorted(replacement_identity))
            )
        cleanup_conditions.extend(
            AdjustmentFactorObservationDB.raw_payload_json.like(
                f'%"{event_key}"%'
            )
            for event_key in cleanup_keys
        )
        async with self.get_async_session() as session:
            if cleanup_conditions:
                result = await session.execute(
                    delete(AdjustmentFactorObservationDB).where(
                        scope,
                        or_(*cleanup_conditions),
                    )
                )
                stats["deleted"] = max(0, int(result.rowcount or 0))
            for item in observations:
                instrument_id = str(item.get("instrument_id") or "").strip()
                ex_date = self._coerce_datetime(item.get("ex_date"))
                item_source = str(
                    item.get("source") or normalized_source
                ).strip().lower()
                item_profile = str(
                    item.get("source_profile") or normalized_profile
                ).strip()
                if (
                    instrument_id not in affected
                    or ex_date is None
                    or item_source != normalized_source
                    or item_profile != normalized_profile
                ):
                    stats["failed"] += 1
                    continue
                session.add(AdjustmentFactorObservationDB(
                    instrument_id=instrument_id,
                    ex_date=ex_date,
                    source=normalized_source,
                    source_profile=normalized_profile,
                    provider_factor=item.get("provider_factor"),
                    provider_cumulative_factor=item.get(
                        "provider_cumulative_factor"
                    ),
                    normalized_factor=item.get("normalized_factor"),
                    normalization_version=str(
                        item.get("normalization_version") or "event_ratio_v1"
                    ),
                    quality_status=str(
                        item.get("quality_status") or "unvalidated"
                    ),
                    ingestion_run_id=ingestion_run_id
                    or item.get("ingestion_run_id"),
                    raw_payload_json=json.dumps(
                        item.get("raw_payload") or {},
                        ensure_ascii=True,
                        default=str,
                        sort_keys=True,
                    ),
                ))
                stats["inserted"] += 1
            await session.commit()
        return stats

    @staticmethod
    def _corporate_action_observation_values(
        row: Dict[str, Any],
        *,
        ingestion_run_id: Optional[str],
    ) -> Dict[str, Any]:
        """Build normalized values for one official corporate-action observation."""
        raw_payload = row.get("raw_payload") or {}
        values = {
            "action_type": str(row.get("action_type") or "unknown"),
            "fiscal_period": row.get("fiscal_period"),
            "announcement_date": FactorObservationRepository._coerce_datetime(
                row.get("announcement_date")
            ),
            "record_date": FactorObservationRepository._coerce_datetime(row.get("record_date")),
            "ex_date": FactorObservationRepository._coerce_datetime(row.get("ex_date")),
            "pay_date": FactorObservationRepository._coerce_datetime(row.get("pay_date")),
            "share_arrival_date": FactorObservationRepository._coerce_datetime(
                row.get("share_arrival_date")
            ),
            "cash_dividend_per_share": row.get("cash_dividend_per_share"),
            "bonus_shares_per_share": row.get("bonus_shares_per_share"),
            "capitalization_shares_per_share": row.get(
                "capitalization_shares_per_share"
            ),
            "rights_shares_per_share": row.get("rights_shares_per_share"),
            "rights_price": row.get("rights_price"),
            "currency": str(row.get("currency") or "CNY"),
            "description": row.get("description"),
            "event_status": str(row.get("event_status") or "unvalidated"),
            "quality_status": str(row.get("quality_status") or "unvalidated"),
            "ingestion_run_id": ingestion_run_id,
            "raw_payload_json": json.dumps(
                raw_payload, ensure_ascii=True, default=str, sort_keys=True
            ),
        }
        hash_values = {
            key: value for key, value in values.items() if key != "ingestion_run_id"
        }
        values["row_hash"] = hashlib.sha256(
            json.dumps(
                hash_values, ensure_ascii=True, default=str, sort_keys=True
            ).encode("utf-8")
        ).hexdigest()
        return values

    async def save_corporate_action_observations(
        self,
        observations: List[Dict[str, Any]],
        *,
        ingestion_run_id: Optional[str] = None,
        include_event_keys: bool = False,
    ) -> Dict[str, Any]:
        """Idempotently persist source-neutral corporate-action evidence."""
        stats: Dict[str, Any] = {
            "inserted": 0,
            "changed": 0,
            "unchanged": 0,
            "reactivated": 0,
            "failed": 0,
        }
        event_keys = {
            "inserted_event_keys": [],
            "changed_event_keys": [],
            "reactivated_event_keys": [],
        }
        if not observations:
            return {**stats, **event_keys} if include_event_keys else stats
        try:
            async with self.get_async_session() as session:
                for row in observations:
                    instrument_id = str(row.get("instrument_id") or "").strip()
                    source = str(row.get("source") or "").strip().lower()
                    source_profile = str(row.get("source_profile") or "").strip()
                    source_event_key = str(row.get("source_event_key") or "").strip()
                    if not all((instrument_id, source, source_profile, source_event_key)):
                        stats["failed"] += 1
                        continue
                    existing = (await session.execute(
                        select(CorporateActionObservationDB).where(
                            CorporateActionObservationDB.instrument_id == instrument_id,
                            CorporateActionObservationDB.source == source,
                            CorporateActionObservationDB.source_profile == source_profile,
                            CorporateActionObservationDB.source_event_key == source_event_key,
                        )
                    )).scalar_one_or_none()
                    values = self._corporate_action_observation_values(
                        row, ingestion_run_id=ingestion_run_id
                    )
                    if existing is None:
                        session.add(CorporateActionObservationDB(
                            instrument_id=instrument_id,
                            source=source,
                            source_profile=source_profile,
                            source_event_key=source_event_key,
                            is_current=True,
                            last_seen_run_id=ingestion_run_id,
                            **values,
                        ))
                        stats["inserted"] += 1
                        event_keys["inserted_event_keys"].append(source_event_key)
                    else:
                        was_current = bool(existing.is_current)
                        if existing.row_hash == values["row_hash"]:
                            existing.ingestion_run_id = ingestion_run_id
                            stats["unchanged"] += 1
                        else:
                            for key, value in values.items():
                                setattr(existing, key, value)
                            existing.row_version = int(existing.row_version or 1) + 1
                            stats["changed"] += 1
                            event_keys["changed_event_keys"].append(source_event_key)
                        existing.is_current = True
                        existing.last_seen_run_id = ingestion_run_id
                        existing.retired_at = None
                        existing.retired_run_id = None
                        existing.retirement_reason = None
                        existing.updated_at = get_shanghai_time()
                        if not was_current:
                            stats["reactivated"] += 1
                            event_keys["reactivated_event_keys"].append(
                                source_event_key
                            )
                await session.commit()
            return {**stats, **event_keys} if include_event_keys else stats
        except Exception as exc:
            self.db_logger.error("Failed to save corporate-action observations: %s", exc)
            failure: Dict[str, Any] = {
                "inserted": 0,
                "changed": 0,
                "unchanged": 0,
                "reactivated": 0,
                "failed": len(observations),
            }
            empty_event_keys = {
                key: [] for key in event_keys
            }
            return (
                {**failure, **empty_event_keys}
                if include_event_keys
                else failure
            )

    @staticmethod
    def _corporate_action_row_in_requested_range(
        row: CorporateActionObservationDB,
        start_date: date,
        end_date: date,
    ) -> bool:
        """Match persisted rows using the same temporal fallback as normalization."""
        candidate = row.ex_date or row.announcement_date
        if candidate is not None:
            candidate_date = candidate.date() if isinstance(candidate, datetime) else candidate
            return start_date <= candidate_date <= end_date
        fiscal_period = str(row.fiscal_period or "")
        year_match = re.search(r"(19|20)\d{2}", fiscal_period)
        return bool(
            year_match
            and start_date.year - 1 <= int(year_match.group(0)) <= end_date.year
        )

    async def reconcile_corporate_action_observation_snapshot(
        self,
        *,
        instrument_id: str,
        source: str,
        source_profile: str,
        requested_start_date: Union[str, date, datetime],
        requested_end_date: Union[str, date, datetime],
        seen_event_keys: List[str],
        ingestion_run_id: Optional[str],
    ) -> int:
        """Retire current rows absent from one complete endpoint snapshot."""
        normalized_source = str(source or "").strip().lower()
        normalized_profile = str(source_profile or "").strip()
        start_dt = self._coerce_datetime(requested_start_date)
        end_dt = self._coerce_datetime(requested_end_date)
        if not all((instrument_id, normalized_source, normalized_profile, start_dt, end_dt)):
            raise ValueError("snapshot identity and requested date range are required")
        start_value = start_dt.date()
        end_value = end_dt.date()
        if end_value < start_value:
            raise ValueError("requested_end_date must not precede requested_start_date")
        seen = {str(value).strip() for value in seen_event_keys if str(value).strip()}
        retired = 0
        async with self.get_async_session() as session:
            rows = (await session.execute(
                select(CorporateActionObservationDB).where(
                    CorporateActionObservationDB.instrument_id == instrument_id,
                    CorporateActionObservationDB.source == normalized_source,
                    CorporateActionObservationDB.source_profile == normalized_profile,
                    CorporateActionObservationDB.is_current.is_(True),
                )
            )).scalars().all()
            now = get_shanghai_time()
            for row in rows:
                if row.source_event_key in seen:
                    continue
                if not self._corporate_action_row_in_requested_range(
                    row, start_value, end_value
                ):
                    continue
                row.is_current = False
                row.retired_at = now
                row.retired_run_id = ingestion_run_id
                row.retirement_reason = "missing_from_complete_source_snapshot"
                row.updated_at = now
                retired += 1
            await session.commit()
        return retired

    async def upsert_corporate_action_instrument_status(
        self,
        row: Dict[str, Any],
    ) -> None:
        """Persist one endpoint-level official source coverage state."""
        instrument_id = str(row.get("instrument_id") or "").strip()
        source = str(row.get("source") or "").strip().lower()
        source_profile = str(row.get("source_profile") or "").strip()
        if not all((instrument_id, source, source_profile)):
            raise ValueError("instrument_id, source, and source_profile are required")
        requested_start_date = self._coerce_datetime(row.get("requested_start_date"))
        requested_end_date = self._coerce_datetime(row.get("requested_end_date"))
        if requested_start_date is None or requested_end_date is None:
            raise ValueError("requested_start_date and requested_end_date are required")
        if requested_end_date < requested_start_date:
            raise ValueError("requested_end_date must not precede requested_start_date")
        async with self.get_async_session() as session:
            existing = (await session.execute(
                select(CorporateActionInstrumentStatusDB).where(
                    CorporateActionInstrumentStatusDB.instrument_id == instrument_id,
                    CorporateActionInstrumentStatusDB.source == source,
                    CorporateActionInstrumentStatusDB.source_profile == source_profile,
                    CorporateActionInstrumentStatusDB.requested_start_date
                    == requested_start_date,
                    CorporateActionInstrumentStatusDB.requested_end_date
                    == requested_end_date,
                )
            )).scalar_one_or_none()
            values = {
                "coverage_status": str(row.get("coverage_status") or "indeterminate"),
                "event_count": int(row.get("event_count") or 0),
                "missing_ex_date_count": int(row.get("missing_ex_date_count") or 0),
                "requested_start_date": requested_start_date,
                "requested_end_date": requested_end_date,
                "earliest_event_date": self._coerce_datetime(
                    row.get("earliest_event_date")
                ),
                "latest_event_date": self._coerce_datetime(
                    row.get("latest_event_date")
                ),
                "error_message": row.get("error_message"),
                "ingestion_run_id": row.get("ingestion_run_id"),
                "last_attempt_at": get_shanghai_time(),
            }
            if existing is None:
                session.add(CorporateActionInstrumentStatusDB(
                    instrument_id=instrument_id,
                    source=source,
                    source_profile=source_profile,
                    **values,
                ))
            else:
                for key, value in values.items():
                    setattr(existing, key, value)
                existing.updated_at = get_shanghai_time()
            await session.commit()

    async def get_corporate_action_observations(
        self,
        *,
        instrument_id: Optional[str] = None,
        source_event_key: Optional[str] = None,
        source: Optional[str] = None,
        source_profile: Optional[str] = None,
        action_type: Optional[str] = None,
        quality_status: Optional[str] = None,
        include_inactive: bool = False,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return a paginated official corporate-action observation page."""
        async with self.get_async_session() as session:
            filters = []
            if instrument_id:
                filters.append(CorporateActionObservationDB.instrument_id == instrument_id)
            if source_event_key:
                filters.append(
                    CorporateActionObservationDB.source_event_key == source_event_key
                )
            if source:
                filters.append(CorporateActionObservationDB.source == source.lower())
            if source_profile:
                filters.append(
                    CorporateActionObservationDB.source_profile == source_profile
                )
            if action_type:
                filters.append(CorporateActionObservationDB.action_type == action_type)
            if quality_status:
                filters.append(
                    CorporateActionObservationDB.quality_status == quality_status
                )
            if not include_inactive:
                filters.append(CorporateActionObservationDB.is_current.is_(True))
            if start_date:
                filters.append(
                    CorporateActionObservationDB.ex_date
                    >= self._coerce_datetime(start_date)
                )
            if end_date:
                filters.append(
                    CorporateActionObservationDB.ex_date
                    < self._coerce_datetime(end_date + timedelta(days=1))
                )
            total = await session.scalar(
                select(func.count()).select_from(CorporateActionObservationDB).where(
                    *filters
                )
            )
            rows = (await session.execute(
                select(CorporateActionObservationDB)
                .where(*filters)
                .order_by(
                    CorporateActionObservationDB.instrument_id,
                    CorporateActionObservationDB.ex_date,
                    CorporateActionObservationDB.announcement_date,
                )
                .offset(offset)
                .limit(limit)
            )).scalars().all()
            items = [{
                "instrument_id": row.instrument_id,
                "source": row.source,
                "source_profile": row.source_profile,
                "source_event_key": row.source_event_key,
                "action_type": row.action_type,
                "fiscal_period": row.fiscal_period,
                "announcement_date": row.announcement_date,
                "record_date": row.record_date,
                "ex_date": row.ex_date,
                "pay_date": row.pay_date,
                "share_arrival_date": row.share_arrival_date,
                "cash_dividend_per_share": row.cash_dividend_per_share,
                "bonus_shares_per_share": row.bonus_shares_per_share,
                "capitalization_shares_per_share": (
                    row.capitalization_shares_per_share
                ),
                "rights_shares_per_share": row.rights_shares_per_share,
                "rights_price": row.rights_price,
                "currency": row.currency,
                "description": row.description,
                "event_status": row.event_status,
                "quality_status": row.quality_status,
                "ingestion_run_id": row.ingestion_run_id,
                "row_hash": row.row_hash,
                "row_version": row.row_version,
                "is_current": bool(row.is_current),
                "last_seen_run_id": row.last_seen_run_id,
                "retired_at": row.retired_at,
                "retired_run_id": row.retired_run_id,
                "retirement_reason": row.retirement_reason,
                "created_at": row.created_at,
                "updated_at": row.updated_at,
            } for row in rows]
            total_value = int(total or 0)
            return {
                "total": total_value,
                "limit": limit,
                "offset": offset,
                "returned": len(items),
                "has_more": offset + len(items) < total_value,
                "items": items,
            }

    async def get_corporate_action_instrument_status_page(
        self,
        *,
        instrument_id: Optional[str] = None,
        source_profile: Optional[str] = None,
        coverage_status: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return endpoint-level official source coverage states."""
        async with self.get_async_session() as session:
            filters = []
            if instrument_id:
                filters.append(
                    CorporateActionInstrumentStatusDB.instrument_id == instrument_id
                )
            if source_profile:
                filters.append(
                    CorporateActionInstrumentStatusDB.source_profile == source_profile
                )
            if coverage_status:
                filters.append(
                    CorporateActionInstrumentStatusDB.coverage_status == coverage_status
                )
            total = await session.scalar(
                select(func.count())
                .select_from(CorporateActionInstrumentStatusDB)
                .where(*filters)
            )
            rows = (await session.execute(
                select(CorporateActionInstrumentStatusDB)
                .where(*filters)
                .order_by(
                    CorporateActionInstrumentStatusDB.instrument_id,
                    CorporateActionInstrumentStatusDB.source_profile,
                    CorporateActionInstrumentStatusDB.requested_start_date,
                    CorporateActionInstrumentStatusDB.requested_end_date,
                )
                .offset(offset)
                .limit(limit)
            )).scalars().all()
            items = [{
                "instrument_id": row.instrument_id,
                "source": row.source,
                "source_profile": row.source_profile,
                "coverage_status": row.coverage_status,
                "event_count": row.event_count,
                "missing_ex_date_count": row.missing_ex_date_count,
                "requested_start_date": row.requested_start_date,
                "requested_end_date": row.requested_end_date,
                "earliest_event_date": row.earliest_event_date,
                "latest_event_date": row.latest_event_date,
                "error_message": row.error_message,
                "ingestion_run_id": row.ingestion_run_id,
                "last_attempt_at": row.last_attempt_at,
            } for row in rows]
            total_value = int(total or 0)
            return {
                "total": total_value,
                "limit": limit,
                "offset": offset,
                "returned": len(items),
                "has_more": offset + len(items) < total_value,
                "items": items,
            }

    async def get_adjustment_factor_observations(
        self,
        *,
        instrument_id: Optional[str] = None,
        source: Optional[str] = None,
        source_profile: Optional[str] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        async with self.get_async_session() as session:
            filters = []
            if instrument_id:
                filters.append(AdjustmentFactorObservationDB.instrument_id == instrument_id)
            if source:
                filters.append(AdjustmentFactorObservationDB.source == source.lower())
            if source_profile:
                filters.append(
                    AdjustmentFactorObservationDB.source_profile == source_profile
                )
            if start_date:
                filters.append(AdjustmentFactorObservationDB.ex_date >= self._coerce_datetime(start_date))
            if end_date:
                filters.append(
                    AdjustmentFactorObservationDB.ex_date
                    < self._coerce_datetime(end_date + timedelta(days=1))
                )
            total = await session.scalar(
                select(func.count()).select_from(AdjustmentFactorObservationDB).where(*filters)
            )
            rows = (await session.execute(
                select(AdjustmentFactorObservationDB)
                .where(*filters)
                .order_by(
                    AdjustmentFactorObservationDB.instrument_id,
                    AdjustmentFactorObservationDB.ex_date,
                    AdjustmentFactorObservationDB.source,
                    AdjustmentFactorObservationDB.source_profile,
                )
                .offset(offset).limit(limit)
            )).scalars().all()
            items = [{
                "instrument_id": row.instrument_id,
                "ex_date": row.ex_date,
                "source": row.source,
                "source_profile": row.source_profile,
                "provider_factor": row.provider_factor,
                "provider_cumulative_factor": row.provider_cumulative_factor,
                "normalized_factor": row.normalized_factor,
                "normalization_version": row.normalization_version,
                "quality_status": row.quality_status,
                "ingestion_run_id": row.ingestion_run_id,
                "created_at": row.created_at,
                "updated_at": row.updated_at,
            } for row in rows]
            return {
                "total": int(total or 0), "limit": limit, "offset": offset,
                "returned": len(items), "has_more": offset + len(items) < int(total or 0),
                "items": items,
            }

    async def list_adjustment_factor_observations(
        self,
        *,
        instrument_ids: Optional[List[str]] = None,
        sources: Optional[List[str]] = None,
        source_profiles: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> List[Dict[str, Any]]:
        """Return complete bounded observation sets for rebuild services."""
        async with self.get_async_session() as session:
            stmt = select(AdjustmentFactorObservationDB)
            if instrument_ids:
                stmt = stmt.where(AdjustmentFactorObservationDB.instrument_id.in_(instrument_ids))
            if sources:
                stmt = stmt.where(
                    AdjustmentFactorObservationDB.source.in_([item.lower() for item in sources])
                )
            if source_profiles:
                stmt = stmt.where(
                    AdjustmentFactorObservationDB.source_profile.in_(source_profiles)
                )
            if start_date:
                stmt = stmt.where(
                    AdjustmentFactorObservationDB.ex_date >= self._coerce_datetime(start_date)
                )
            if end_date:
                stmt = stmt.where(
                    AdjustmentFactorObservationDB.ex_date
                    < self._coerce_datetime(end_date + timedelta(days=1))
                )
            rows = (await session.execute(stmt.order_by(
                AdjustmentFactorObservationDB.instrument_id,
                AdjustmentFactorObservationDB.source,
                AdjustmentFactorObservationDB.source_profile,
                AdjustmentFactorObservationDB.ex_date,
            ))).scalars().all()
            return [{
                "instrument_id": row.instrument_id,
                "ex_date": row.ex_date,
                "source": row.source,
                "source_profile": row.source_profile,
                "provider_factor": row.provider_factor,
                "provider_cumulative_factor": row.provider_cumulative_factor,
                "normalized_factor": row.normalized_factor,
                "normalization_version": row.normalization_version,
                "quality_status": row.quality_status,
                "ingestion_run_id": row.ingestion_run_id,
            } for row in rows]

    async def get_quote_evidence_for_event_dates(
        self,
        event_dates: List[tuple[str, date]],
        *,
        effective_end_date: Optional[date] = None,
        effective_end_dates_by_instrument: Optional[
            Mapping[str, date]
        ] = None,
        align_to_next_observed_trade: bool = False,
    ) -> List[Dict[str, Any]]:
        """Return bounded unadjusted quote evidence for each source event date.

        A source date may fall on a weekend, holiday, or suspended session.
        Callers may explicitly select next-observed-trade alignment with a
        finite end date so a long suspension becomes effective on its first
        resumed session. Other callers retain the conservative fourteen-day
        lookup unless a positive-close suspension row proves the wider gap.
        Per-instrument bounds cap the global end date, normally at delisting.
        The factor formula must use the prior trading session's raw close. An
        ex-date row's ``pre_close`` may already be an exchange or provider
        adjusted reference price, and suspended placeholder rows are not valid
        effective sessions.
        """
        if effective_end_date is not None and not isinstance(
            effective_end_date, date
        ):
            raise ValueError("effective_end_date must be a date")
        if align_to_next_observed_trade and effective_end_date is None:
            raise ValueError(
                "effective_end_date is required for next-observed-trade "
                "alignment"
            )
        normalized_instrument_bounds: Dict[str, date] = {}
        for instrument_id, bound in (
            effective_end_dates_by_instrument or {}
        ).items():
            normalized_id = str(instrument_id).strip()
            if not normalized_id:
                continue
            if not isinstance(bound, date):
                raise ValueError(
                    "effective_end_dates_by_instrument values must be dates"
                )
            normalized_instrument_bounds[normalized_id] = bound
        normalized = sorted({
            (str(instrument_id).strip(), parsed_date)
            for instrument_id, parsed_date in event_dates
            if str(instrument_id).strip() and isinstance(parsed_date, date)
        })
        rows: List[Dict[str, Any]] = []
        async with self.get_async_session() as session:
            for offset in range(0, len(normalized), 200):
                chunk = normalized[offset: offset + 200]
                values_sql = ", ".join(
                    (
                        f"(:instrument_{index}, :date_{index}, "
                        f":effective_end_date_{index})"
                    )
                    for index in range(len(chunk))
                )
                parameters: Dict[str, Any] = {}
                for index, (instrument_id, source_date) in enumerate(chunk):
                    parameters[f"instrument_{index}"] = instrument_id
                    parameters[f"date_{index}"] = source_date.isoformat()
                    instrument_bound = normalized_instrument_bounds.get(
                        instrument_id
                    )
                    bounded_end = effective_end_date
                    if instrument_bound is not None:
                        bounded_end = (
                            min(bounded_end, instrument_bound)
                            if bounded_end is not None
                            else instrument_bound
                        )
                    parameters[f"effective_end_date_{index}"] = (
                        bounded_end.isoformat()
                        if bounded_end is not None else None
                    )
                parameters["align_to_next_observed_trade"] = (
                    1 if align_to_next_observed_trade else 0
                )
                result = await session.execute(text(f"""
                    WITH requested(
                        instrument_id,
                        source_date,
                        effective_end_date
                    ) AS (
                        VALUES {values_sql}
                    ), requested_state AS MATERIALIZED (
                        SELECT requested.instrument_id,
                               requested.source_date,
                               requested.effective_end_date,
                               CASE
                                   WHEN requested.effective_end_date IS NULL
                                   THEN NULL
                                   ELSE (
                                       SELECT q.tradestatus
                                       FROM daily_quotes q
                                       WHERE q.instrument_id
                                             = requested.instrument_id
                                         AND q.time >= datetime(
                                             requested.source_date
                                         )
                                         AND q.time < datetime(
                                             requested.effective_end_date,
                                             '+1 day'
                                         )
                                         AND q.close > 0
                                       ORDER BY q.time
                                       LIMIT 1
                                   )
                               END AS first_quote_tradestatus
                        FROM requested
                    ), evidence AS MATERIALIZED (
                        SELECT requested_state.instrument_id,
                               requested_state.source_date,
                               (
                                   SELECT q.time
                                   FROM daily_quotes q
                                   WHERE q.instrument_id
                                         = requested_state.instrument_id
                                     AND q.time >= datetime(
                                         requested_state.source_date
                                     )
                                     AND q.time < CASE
                                         WHEN :align_to_next_observed_trade = 1
                                         THEN datetime(
                                             requested_state
                                                 .effective_end_date,
                                             '+1 day'
                                         )
                                         WHEN requested_state
                                              .effective_end_date IS NULL
                                         THEN datetime(
                                             requested_state.source_date,
                                             '+15 day'
                                         )
                                         WHEN requested_state
                                              .first_quote_tradestatus = 0
                                         THEN datetime(
                                             requested_state
                                                 .effective_end_date,
                                             '+1 day'
                                         )
                                         ELSE min(
                                             datetime(
                                                 requested_state.source_date,
                                                 '+15 day'
                                             ),
                                             datetime(
                                                 requested_state
                                                     .effective_end_date,
                                                 '+1 day'
                                             )
                                         )
                                     END
                                     AND q.tradestatus = 1
                                     AND q.close > 0
                                   ORDER BY q.time
                                   LIMIT 1
                               ) AS effective_time
                        FROM requested_state
                    )
                    SELECT evidence.instrument_id,
                           evidence.source_date,
                           date(evidence.effective_time) AS effective_date,
                           (
                               SELECT q.close
                               FROM daily_quotes q
                               WHERE q.instrument_id = evidence.instrument_id
                                 AND q.time < evidence.effective_time
                                 AND q.tradestatus = 1
                                 AND q.close > 0
                               ORDER BY q.time DESC
                               LIMIT 1
                           ) AS pre_close,
                           (
                               SELECT q.close
                               FROM daily_quotes q
                               WHERE q.instrument_id = evidence.instrument_id
                                 AND q.time = evidence.effective_time
                                 AND q.tradestatus = 1
                                 AND q.close > 0
                               ORDER BY q.time
                               LIMIT 1
                           ) AS close
                    FROM evidence
                    ORDER BY evidence.instrument_id, evidence.source_date
                """), parameters)
                rows.extend(dict(row) for row in result.mappings().all())
        return rows
