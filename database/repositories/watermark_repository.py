"""Change-watermark and operational-watermark repository for ``quotes.db``."""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any, Callable, Dict, Mapping, Optional, Union

from sqlalchemy import asc, func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

from database.models import DataChangeLogDB, OperationalWatermarkDB
from utils.date_utils import get_shanghai_time

from .common import QuoteRepositoryBase, coerce_datetime


class WatermarkRepository(QuoteRepositoryBase):
    """Persistence repository for ``data_change_log`` and ``operational_watermarks``."""

    def __init__(
        self,
        db: Any = None,
        session_provider: Optional[Callable[[], Any]] = None,
        sync_session_provider: Optional[Callable[[], Any]] = None,
        db_logger: Any = None,
        config_manager: Any = None,
    ) -> None:
        super().__init__(
            db=db,
            session_provider=session_provider,
            sync_session_provider=sync_session_provider,
            db_logger=db_logger,
            config_manager=config_manager,
        )

    def _change_watermark_config(self) -> Dict[str, Any]:
        """Return sanitized change watermark config with conservative defaults."""
        get_settings = getattr(self.config_manager, "get_settings", None)
        if callable(get_settings):
            return get_settings().database.change_watermark.model_dump()
        cfg = self.config_manager.get_nested("database_config.change_watermark", {}) or {}
        return cfg if isinstance(cfg, dict) else {}

    def _change_watermark_int_config(self, key: str, default: int) -> int:
        cfg = self._change_watermark_config()
        try:
            value = int(cfg.get(key, default) or default)
        except (TypeError, ValueError):
            self.db_logger.warning(
                "Invalid change watermark config %s=%r, using default %s",
                key,
                cfg.get(key),
                default,
            )
            value = default
        return max(1, value)

    def _change_watermark_enabled_map(
        self,
        key: str,
        defaults: Dict[str, bool],
    ) -> Dict[str, bool]:
        cfg = self._change_watermark_config()
        configured = cfg.get(key) or {}
        if not isinstance(configured, dict):
            configured = {}
        return {
            name: bool(configured.get(name, enabled))
            for name, enabled in defaults.items()
        }

    def _is_changelog_enabled(self, domain: str, dataset: str) -> bool:
        """Return whether one domain/dataset should emit persistent changelog rows."""
        cfg = self._change_watermark_config()
        if cfg.get("enabled", True) is False:
            return False
        domains = cfg.get("domains") or {}
        datasets = cfg.get("datasets") or {}
        domains = domains if isinstance(domains, dict) else {}
        datasets = datasets if isinstance(datasets, dict) else {}
        if domain in domains and not bool(domains[domain]):
            return False
        if dataset in datasets and not bool(datasets[dataset]):
            return False
        return True

    @staticmethod
    def _change_log_record(
        *,
        domain: str,
        dataset: str,
        change_type: str,
        business_key: Dict[str, Any],
        instrument_id: Optional[str] = None,
        series_id: Optional[str] = None,
        observation_date: Optional[datetime] = None,
        period: Optional[str] = None,
        old_hash: Optional[str] = None,
        new_hash: Optional[str] = None,
        row_version: Optional[int] = None,
        source: Optional[str] = None,
        source_mode: Optional[str] = None,
        source_profile: Optional[str] = None,
        ingestion_run_id: Optional[str] = None,
        batch_id: Optional[str] = None,
    ) -> DataChangeLogDB:
        return DataChangeLogDB(
            domain=domain,
            dataset=dataset,
            change_type=change_type,
            business_key_json=json.dumps(
                business_key, ensure_ascii=False, sort_keys=True, default=str
            ),
            instrument_id=instrument_id,
            series_id=series_id,
            observation_date=observation_date,
            period=period,
            old_hash=old_hash,
            new_hash=new_hash,
            row_version=row_version,
            source=source,
            source_mode=source_mode,
            source_profile=source_profile,
            ingestion_run_id=ingestion_run_id,
            batch_id=batch_id,
            changed_at=get_shanghai_time(),
        )

    @staticmethod
    def _serialize_change_log_row(row: DataChangeLogDB) -> Dict[str, Any]:
        try:
            business_key = json.loads(row.business_key_json)
        except (TypeError, json.JSONDecodeError):
            business_key = {}
        return {
            "sequence_id": row.sequence_id,
            "domain": row.domain,
            "dataset": row.dataset,
            "change_type": row.change_type,
            "business_key": business_key,
            "instrument_id": row.instrument_id,
            "series_id": row.series_id,
            "observation_date": row.observation_date,
            "period": row.period,
            "old_hash": row.old_hash,
            "new_hash": row.new_hash,
            "row_version": row.row_version,
            "source": row.source,
            "source_mode": row.source_mode,
            "source_profile": row.source_profile,
            "ingestion_run_id": row.ingestion_run_id,
            "batch_id": row.batch_id,
            "changed_at": row.changed_at,
        }

    async def get_change_watermark(
        self,
        *,
        domain: Optional[str] = None,
        dataset: Optional[str] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """Return the latest local-observed changelog sequence."""
        try:
            async with self._session_context(session) as (active_session, _):
                stmt = select(func.max(DataChangeLogDB.sequence_id))
                if domain:
                    stmt = stmt.where(DataChangeLogDB.domain == domain)
                if dataset:
                    stmt = stmt.where(DataChangeLogDB.dataset == dataset)
                latest = await active_session.scalar(stmt)
                return {
                    "domain": domain,
                    "dataset": dataset,
                    "latest_sequence": int(latest or 0),
                    "is_empty": latest is None,
                }
        except Exception as e:
            self.db_logger.error("Failed to get change watermark: %s", e)
            raise

    async def get_data_changes(
        self,
        *,
        since_sequence: int = 0,
        domain: Optional[str] = None,
        dataset: Optional[str] = None,
        instrument_id: Optional[str] = None,
        series_id: Optional[str] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        limit: Optional[int] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """List changelog records after a sequence in stable ascending order."""
        if since_sequence < 0:
            raise ValueError("since_sequence must be >= 0")
        if limit is None:
            limit = self._change_watermark_int_config("default_limit", 1000)
        if limit <= 0:
            raise ValueError("limit must be > 0")
        limit = min(int(limit), self._change_watermark_int_config("max_limit", 5000))

        start_dt = coerce_datetime(start_date)
        end_dt = coerce_datetime(end_date)
        async with self._session_context(session) as (active_session, _):
            stmt = select(DataChangeLogDB).where(
                DataChangeLogDB.sequence_id > since_sequence
            )
            latest_stmt = select(func.max(DataChangeLogDB.sequence_id))
            if domain:
                stmt = stmt.where(DataChangeLogDB.domain == domain)
                latest_stmt = latest_stmt.where(DataChangeLogDB.domain == domain)
            if dataset:
                stmt = stmt.where(DataChangeLogDB.dataset == dataset)
                latest_stmt = latest_stmt.where(DataChangeLogDB.dataset == dataset)
            if instrument_id:
                stmt = stmt.where(DataChangeLogDB.instrument_id == instrument_id)
                latest_stmt = latest_stmt.where(
                    DataChangeLogDB.instrument_id == instrument_id
                )
            if series_id:
                stmt = stmt.where(DataChangeLogDB.series_id == series_id)
                latest_stmt = latest_stmt.where(DataChangeLogDB.series_id == series_id)
            if start_dt:
                stmt = stmt.where(DataChangeLogDB.observation_date >= start_dt)
                latest_stmt = latest_stmt.where(
                    DataChangeLogDB.observation_date >= start_dt
                )
            if end_dt:
                stmt = stmt.where(DataChangeLogDB.observation_date <= end_dt)
                latest_stmt = latest_stmt.where(
                    DataChangeLogDB.observation_date <= end_dt
                )

            stmt = stmt.order_by(asc(DataChangeLogDB.sequence_id)).limit(limit + 1)
            result = await active_session.execute(stmt)
            rows = result.scalars().all()
            has_more = len(rows) > limit
            page_rows = rows[:limit]
            changes = [self._serialize_change_log_row(row) for row in page_rows]
            latest_available = await active_session.scalar(latest_stmt)
            latest_returned = changes[-1]["sequence_id"] if changes else since_sequence
            return {
                "since_sequence": since_sequence,
                "latest_sequence": int(latest_available or 0),
                "latest_returned_sequence": int(latest_returned or 0),
                "next_sequence": int(latest_returned or since_sequence),
                "has_more": has_more,
                "limit": limit,
                "count": len(changes),
                "changes": changes,
            }

    async def get_change_watermark_health(
        self,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """Return a compact operational health snapshot for P0 change watermarks."""
        cfg = self._change_watermark_config()
        domains = self._change_watermark_enabled_map(
            "domains",
            {"quotes": True, "adjustment_factor": True},
        )
        datasets = self._change_watermark_enabled_map(
            "datasets",
            {"daily_quotes": True, "adjustment_factors": True},
        )
        try:
            async with self._session_context(session) as (active_session, _):
                total_rows = await active_session.scalar(
                    select(func.count(DataChangeLogDB.sequence_id))
                )
                latest_rows = await active_session.execute(
                    select(
                        DataChangeLogDB.domain,
                        func.max(DataChangeLogDB.sequence_id),
                    )
                    .group_by(DataChangeLogDB.domain)
                    .order_by(DataChangeLogDB.domain)
                )
                latest_by_domain = {
                    domain: int(sequence or 0)
                    for domain, sequence in latest_rows.all()
                }
            return {
                "enabled": bool(cfg.get("enabled", True)),
                "domains": domains,
                "datasets": datasets,
                "latest_by_domain": latest_by_domain,
                "total_change_rows": int(total_rows or 0),
                "default_limit": self._change_watermark_int_config("default_limit", 1000),
                "max_limit": self._change_watermark_int_config("max_limit", 5000),
            }
        except Exception as e:
            self.db_logger.error("Failed to get change watermark health: %s", e)
            return {
                "enabled": bool(cfg.get("enabled", True)),
                "domains": domains,
                "datasets": datasets,
                "latest_by_domain": {},
                "total_change_rows": 0,
                "status": "error",
                "error": str(e),
            }

    async def upsert_operational_watermark(
        self,
        *,
        watermark_name: str,
        status: str,
        attempted_through: Union[date, datetime, str],
        metadata: Optional[Mapping[str, Any]] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """Record an attempt while advancing success only on full success."""
        name = str(watermark_name or "").strip()
        normalized_status = str(status or "").strip().lower()
        if not name:
            raise ValueError("watermark_name is required")
        if normalized_status not in {"success", "failed", "partial"}:
            raise ValueError("watermark status must be success, partial, or failed")
        attempted = coerce_datetime(attempted_through)
        completed_at = get_shanghai_time().replace(tzinfo=None)
        async with self._session_context(session) as (active_session, owns_session):
            row = (
                await active_session.execute(
                    select(OperationalWatermarkDB).where(
                        OperationalWatermarkDB.watermark_name == name
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                row = OperationalWatermarkDB(watermark_name=name)
                active_session.add(row)
            row.last_attempted_through = attempted
            row.last_status = normalized_status
            row.completed_at = completed_at
            row.metadata_json = json.dumps(
                dict(metadata or {}),
                ensure_ascii=True,
                default=str,
                sort_keys=True,
            )
            if normalized_status == "success" and (
                row.successful_through is None or attempted > row.successful_through
            ):
                row.successful_through = attempted
            row.updated_at = completed_at
            result = {
                "watermark_name": name,
                "successful_through": row.successful_through,
                "last_attempted_through": row.last_attempted_through,
                "last_status": row.last_status,
                "completed_at": row.completed_at,
                "metadata": dict(metadata or {}),
            }
            if owns_session:
                await active_session.commit()
            else:
                await active_session.flush()
            return result

    async def get_operational_watermark(
        self,
        watermark_name: str,
        *,
        session: Optional[AsyncSession] = None,
    ) -> Optional[Dict[str, Any]]:
        """Read one compact dependency watermark."""
        name = str(watermark_name or "").strip()
        async with self._session_context(session) as (active_session, _):
            row = (
                await active_session.execute(
                    select(OperationalWatermarkDB).where(
                        OperationalWatermarkDB.watermark_name == name
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                return None
            try:
                metadata = json.loads(row.metadata_json or "{}")
            except json.JSONDecodeError:
                metadata = {"metadata_error": "invalid_json"}
            return {
                "watermark_name": row.watermark_name,
                "successful_through": row.successful_through,
                "last_attempted_through": row.last_attempted_through,
                "last_status": row.last_status,
                "completed_at": row.completed_at,
                "metadata": metadata,
            }
