"""Unified facade repository for corporate actions and adjustment factors."""

from __future__ import annotations

import hashlib
import json
import math
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Mapping, Optional, Sequence, Union

import pandas as pd
from sqlalchemy import delete, func, literal, union_all
from sqlalchemy.future import select

from utils.date_utils import get_shanghai_time

from ..models import (
    AdjustmentFactorDB,
    AdjustmentFactorTdxDB,
    CorporateActionInstrumentStatusDB,
    DailyQuoteDB,
    DataChangeLogDB,
)
from .common import QuoteRepositoryBase
from .canonical_factor_promotion_repository import CanonicalFactorPromotionRepository
from .canonical_factor_repository import CanonicalFactorRepository
from .corporate_action_evidence_repository import (
    CorporateActionEvidenceRepository,
)
from .corporate_action_review_repository import CorporateActionReviewRepository
from .factor_observation_repository import FactorObservationRepository

DAILY_FACTOR_RETRY_SOURCE = "governance"
DAILY_FACTOR_RETRY_PROFILE = "daily_factor_retry"
DAILY_FACTOR_RETRY_STATUS = "pending_factor_rebuild"
DAILY_FACTOR_RETRY_START = datetime(1990, 12, 19)
DAILY_FACTOR_RETRY_END = datetime(9999, 12, 31)


class CorporateActionQuoteRepository(QuoteRepositoryBase):
    """Facade repository composing the 5 corporate-action & factor sub-repositories."""

    _OFFICIAL_REFERENCE_PRICE_FACTOR_BASIS_NOTE = (
        CanonicalFactorRepository._OFFICIAL_REFERENCE_PRICE_FACTOR_BASIS_NOTE
    )

    def __init__(
        self,
        db: Any = None,
        session_provider: Any = None,
        sync_session_provider: Any = None,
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
        common_kwargs = dict(
            db=self.db,
            session_provider=self.get_async_session,
            sync_session_provider=self.get_session,
            db_logger=self.db_logger,
            config_manager=self.config_manager,
        )
        self.factor_observation_repo = FactorObservationRepository(**common_kwargs)
        self.corporate_action_evidence_repo = CorporateActionEvidenceRepository(
            **common_kwargs
        )
        self.corporate_action_review_repo = CorporateActionReviewRepository(
            **common_kwargs,
            evidence_repo=self.corporate_action_evidence_repo,
        )
        self.canonical_factor_repo = CanonicalFactorRepository(**common_kwargs)
        self.canonical_factor_promotion_repo = CanonicalFactorPromotionRepository(
            **common_kwargs,
            canonical_repo=self.canonical_factor_repo,
        )
        self.canonical_factor_repo.set_promotion_repo(
            self.canonical_factor_promotion_repo
        )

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

    @classmethod
    def _canonical_hash_value(cls, value: Any) -> Any:
        if value is None:
            return None
        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass
        if isinstance(value, datetime):
            return value.date().isoformat()
        if isinstance(value, date):
            return value.isoformat()
        if isinstance(value, (bool, int)):
            return value
        if isinstance(value, float):
            if not math.isfinite(value):
                return None
            try:
                return format(Decimal(str(value)).normalize(), "f")
            except InvalidOperation:
                return str(value)
        if isinstance(value, Decimal):
            return format(value.normalize(), "f")
        if isinstance(value, dict):
            return {str(k): cls._canonical_hash_value(v) for k, v in sorted(value.items())}
        if isinstance(value, (list, tuple)):
            return [cls._canonical_hash_value(v) for v in value]
        return str(value)

    @classmethod
    def _semantic_hash(cls, values: Dict[str, Any]) -> str:
        payload = {k: cls._canonical_hash_value(values.get(k)) for k in sorted(values.keys())}
        encoded = json.dumps(
            payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    @classmethod
    def _adjustment_factor_payload(cls, factor: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "instrument_id": factor.get("instrument_id"),
            "ex_date": cls._coerce_datetime(factor.get("ex_date")),
            "factor": float(factor.get("factor", 1.0) or 1.0),
            "cumulative_factor": float(factor.get("cumulative_factor", 1.0) or 1.0),
            "dividend": float(factor.get("dividend", 0.0) or 0.0),
            "bonus_shares": float(factor.get("bonus_shares", 0.0) or 0.0),
            "rights_shares": float(factor.get("rights_shares", 0.0) or 0.0),
            "rights_price": float(factor.get("rights_price", 0.0) or 0.0),
            "event_type": factor.get("event_type"),
            "source": factor.get("source"),
        }

    @classmethod
    def _adjustment_factor_hash(cls, payload: Dict[str, Any]) -> str:
        return cls._semantic_hash(payload)

    @staticmethod
    def _empty_write_stats() -> Dict[str, int]:
        return {
            "inserted": 0,
            "changed": 0,
            "unchanged": 0,
            "skipped": 0,
            "failed": 0,
            "changelog_written": 0,
        }

    def _is_changelog_enabled(self, domain: str, dataset: str) -> bool:
        get_settings = getattr(self.config_manager, "get_settings", None)
        if callable(get_settings):
            cfg = get_settings().database.change_watermark.model_dump()
        else:
            cfg = self.config_manager.get_nested("database_config.change_watermark", {}) or {}
            if not isinstance(cfg, dict):
                cfg = {}
        if cfg.get("enabled", True) is False:
            return False
        domains = cfg.get("domains") or {}
        datasets = cfg.get("datasets") or {}
        if isinstance(domains, dict) and domain in domains and not bool(domains[domain]):
            return False
        if isinstance(datasets, dict) and dataset in datasets and not bool(datasets[dataset]):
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

    async def get_corporate_action_daily_factor_retry_instrument_ids(
        self,
        instrument_ids: Optional[List[str]] = None,
    ) -> List[str]:
        """Return independently persisted daily factor-rebuild retries."""
        normalized_ids = sorted({
            str(item).strip()
            for item in (instrument_ids or [])
            if str(item).strip()
        })
        try:
            async with self.get_async_session() as session:
                stmt = select(
                    CorporateActionInstrumentStatusDB.instrument_id
                ).where(
                    CorporateActionInstrumentStatusDB.source
                    == DAILY_FACTOR_RETRY_SOURCE,
                    CorporateActionInstrumentStatusDB.source_profile
                    == DAILY_FACTOR_RETRY_PROFILE,
                    CorporateActionInstrumentStatusDB.coverage_status
                    == DAILY_FACTOR_RETRY_STATUS,
                )
                if normalized_ids:
                    stmt = stmt.where(
                        CorporateActionInstrumentStatusDB.instrument_id.in_(
                            normalized_ids
                        )
                    )
                rows = (await session.execute(stmt)).scalars().all()
                return sorted({
                    str(item).strip() for item in rows if str(item).strip()
                })
        except Exception as exc:
            self.db_logger.error(
                "Failed to load corporate-action daily factor retries: %s",
                exc,
            )
            raise

    async def replace_corporate_action_daily_factor_retry_instruments(
        self,
        pending_instrument_ids: List[str],
        *,
        scope_instrument_ids: List[str],
    ) -> Dict[str, int]:
        """Replace factor retries only inside the current maintenance scope."""
        scope_ids = sorted({
            str(item).strip()
            for item in scope_instrument_ids
            if str(item).strip()
        })
        scope_id_set = set(scope_ids)
        pending_ids = {
            str(item).strip()
            for item in pending_instrument_ids
            if str(item).strip() in scope_id_set
        }
        if not scope_ids:
            return {"inserted": 0, "cleared": 0, "pending": 0}
        async with self.get_async_session() as session:
            existing_ids = set((await session.execute(
                select(
                    CorporateActionInstrumentStatusDB.instrument_id
                ).where(
                    CorporateActionInstrumentStatusDB.source
                    == DAILY_FACTOR_RETRY_SOURCE,
                    CorporateActionInstrumentStatusDB.source_profile
                    == DAILY_FACTOR_RETRY_PROFILE,
                    CorporateActionInstrumentStatusDB.coverage_status
                    == DAILY_FACTOR_RETRY_STATUS,
                    CorporateActionInstrumentStatusDB.instrument_id.in_(
                        scope_ids
                    ),
                )
            )).scalars().all())
            cleared_ids = existing_ids - pending_ids
            if cleared_ids:
                await session.execute(
                    delete(CorporateActionInstrumentStatusDB).where(
                        CorporateActionInstrumentStatusDB.source
                        == DAILY_FACTOR_RETRY_SOURCE,
                        CorporateActionInstrumentStatusDB.source_profile
                        == DAILY_FACTOR_RETRY_PROFILE,
                        CorporateActionInstrumentStatusDB.instrument_id.in_(
                            sorted(cleared_ids)
                        ),
                    )
                )
            inserted_ids = pending_ids - existing_ids
            now = get_shanghai_time()
            for instrument_id in sorted(inserted_ids):
                session.add(CorporateActionInstrumentStatusDB(
                    instrument_id=instrument_id,
                    source=DAILY_FACTOR_RETRY_SOURCE,
                    source_profile=DAILY_FACTOR_RETRY_PROFILE,
                    coverage_status=DAILY_FACTOR_RETRY_STATUS,
                    event_count=0,
                    missing_ex_date_count=0,
                    requested_start_date=DAILY_FACTOR_RETRY_START,
                    requested_end_date=DAILY_FACTOR_RETRY_END,
                    ingestion_run_id="a_share_cninfo_corporate_action_daily_sync",
                    last_attempt_at=now,
                ))
            await session.commit()
        return {
            "inserted": len(inserted_ids),
            "cleared": len(cleared_ids),
            "pending": len(pending_ids),
        }

    async def save_adjustment_factors(
        self,
        factors: List[Dict[str, Any]],
        *,
        return_stats: bool = False,
    ) -> Union[int, Dict[str, int]]:
        """批量保存复权因子（upsert 语义）

        Args:
            factors: 复权因子列表, 每项含:
                instrument_id, ex_date, factor, cumulative_factor,
                dividend, bonus_shares, rights_shares, rights_price,
                event_type, source

        Returns:
            默认返回成功插入或语义更新的记录数; return_stats=True 时返回增量写入计数。
        """
        if not factors:
            return self._empty_write_stats() if return_stats else 0

        saved_count = 0
        stats = self._empty_write_stats()
        try:
            emit_changelog = self._is_changelog_enabled(
                "adjustment_factor", "adjustment_factors"
            )
            async with self.get_async_session() as session:
                for f in factors:
                    try:
                        payload = self._adjustment_factor_payload(f)
                        instrument_id = payload.get('instrument_id')
                        ex_date = payload.get('ex_date')
                        if not instrument_id or not ex_date:
                            stats["skipped"] += 1
                            continue
                        payload["row_hash"] = self._adjustment_factor_hash(payload)

                        # 检查是否已存在
                        stmt = select(AdjustmentFactorDB).where(
                            AdjustmentFactorDB.instrument_id == instrument_id,
                            AdjustmentFactorDB.ex_date == ex_date
                        )
                        result = await session.execute(stmt)
                        existing = result.scalar_one_or_none()

                        if existing:
                            old_hash = existing.row_hash or self._adjustment_factor_hash({
                                "instrument_id": existing.instrument_id,
                                "ex_date": existing.ex_date,
                                "factor": existing.factor,
                                "cumulative_factor": existing.cumulative_factor,
                                "dividend": existing.dividend,
                                "bonus_shares": existing.bonus_shares,
                                "rights_shares": existing.rights_shares,
                                "rights_price": existing.rights_price,
                                "event_type": existing.event_type,
                                "source": existing.source,
                            })
                            if old_hash == payload["row_hash"]:
                                if existing.row_hash is None:
                                    existing.row_hash = old_hash
                                if not existing.row_version:
                                    existing.row_version = 1
                                stats["unchanged"] += 1
                                saved_count += 1
                                continue

                            next_version = (existing.row_version or 1) + 1
                            for field in (
                                "factor", "cumulative_factor", "dividend",
                                "bonus_shares", "rights_shares", "rights_price",
                                "event_type", "source",
                            ):
                                setattr(existing, field, payload.get(field))
                            existing.row_hash = payload["row_hash"]
                            existing.row_version = next_version
                            existing.updated_at = get_shanghai_time()
                            if emit_changelog:
                                session.add(self._change_log_record(
                                    domain="adjustment_factor",
                                    dataset="adjustment_factors",
                                    change_type="update",
                                    business_key={
                                        "instrument_id": instrument_id,
                                        "ex_date": ex_date.date().isoformat(),
                                    },
                                    instrument_id=instrument_id,
                                    observation_date=ex_date,
                                    old_hash=old_hash,
                                    new_hash=payload["row_hash"],
                                    row_version=next_version,
                                    source=payload.get("source"),
                                ))
                                stats["changelog_written"] += 1
                            stats["changed"] += 1
                        else:
                            # 新增
                            new_record = AdjustmentFactorDB(
                                instrument_id=instrument_id,
                                ex_date=ex_date,
                                factor=payload["factor"],
                                cumulative_factor=payload["cumulative_factor"],
                                dividend=payload["dividend"],
                                bonus_shares=payload["bonus_shares"],
                                rights_shares=payload["rights_shares"],
                                rights_price=payload["rights_price"],
                                event_type=payload["event_type"],
                                source=payload["source"],
                                row_hash=payload["row_hash"],
                                row_version=1,
                            )
                            session.add(new_record)
                            if emit_changelog:
                                session.add(self._change_log_record(
                                    domain="adjustment_factor",
                                    dataset="adjustment_factors",
                                    change_type="insert",
                                    business_key={
                                        "instrument_id": instrument_id,
                                        "ex_date": ex_date.date().isoformat(),
                                    },
                                    instrument_id=instrument_id,
                                    observation_date=ex_date,
                                    old_hash=None,
                                    new_hash=payload["row_hash"],
                                    row_version=1,
                                    source=payload.get("source"),
                                ))
                                stats["changelog_written"] += 1
                            stats["inserted"] += 1

                        saved_count += 1
                    except Exception as row_e:
                        stats["failed"] += 1
                        self.db_logger.warning(
                            "Failed to save adjustment factor for %s: %s",
                            f.get('instrument_id'), row_e
                        )
                        continue

                await session.commit()

            self.db_logger.info(
                "Saved %d adjustment factors with CDC counters: %s",
                saved_count, stats
            )
            return stats if return_stats else saved_count

        except Exception as e:
            self.db_logger.error("Failed to save adjustment factors: %s", e)
            if return_stats:
                skipped = int(stats.get("skipped", 0) or 0)
                failed = int(stats.get("failed", 0) or 0)
                stats = self._empty_write_stats()
                stats["skipped"] = skipped
                stats["failed"] = max(failed, len(factors) - skipped)
                return stats
            return 0

    async def get_adjustment_factors(
        self,
        instrument_id: str,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
    ) -> List[Dict[str, Any]]:
        """查询指定品种的复权因子

        Args:
            instrument_id: 品种ID
            start_date: 开始日期（可选）
            end_date: 结束日期（可选）

        Returns:
            复权因子列表, 按 ex_date 升序
        """
        try:
            async with self.get_async_session() as session:
                from sqlalchemy import select
                stmt = select(AdjustmentFactorDB).where(
                    AdjustmentFactorDB.instrument_id == instrument_id
                )

                if start_date:
                    stmt = stmt.where(AdjustmentFactorDB.ex_date >= start_date)
                if end_date:
                    stmt = stmt.where(AdjustmentFactorDB.ex_date <= end_date)

                stmt = stmt.order_by(AdjustmentFactorDB.ex_date.asc())
                result = await session.execute(stmt)
                rows = result.scalars().all()

                return [
                    {
                        'instrument_id': r.instrument_id,
                        'ex_date': r.ex_date,
                        'factor': r.factor,
                        'cumulative_factor': r.cumulative_factor,
                        'dividend': r.dividend,
                        'bonus_shares': r.bonus_shares,
                        'rights_shares': r.rights_shares,
                        'rights_price': r.rights_price,
                        'event_type': r.event_type,
                        'source': r.source,
                    }
                    for r in rows
                ]

        except Exception as e:
            self.db_logger.error(
                "Failed to get adjustment factors for %s: %s",
                instrument_id, e
            )
            return []

    async def get_latest_cumulative_factor(
        self, instrument_id: str
    ) -> float:
        """获取指定品种最新的累积后复权因子

        Returns:
            最新的累积因子, 无记录时返回 1.0
        """
        try:
            async with self.get_async_session() as session:
                from sqlalchemy import select
                stmt = (
                    select(AdjustmentFactorDB.cumulative_factor)
                    .where(AdjustmentFactorDB.instrument_id == instrument_id)
                    .order_by(AdjustmentFactorDB.ex_date.desc())
                    .limit(1)
                )
                result = await session.execute(stmt)
                row = result.scalar_one_or_none()
                return float(row) if row is not None else 1.0

        except Exception as e:
            self.db_logger.error(
                "Failed to get latest cumulative factor for %s: %s",
                instrument_id, e
            )
            return 1.0

    async def prepare_legacy_factor_appends(
        self,
        factors: List[Dict[str, Any]],
    ) -> tuple[List[Dict[str, Any]], Dict[str, int]]:
        """Rebase only new tail events; historical rows remain observation-only."""
        from data_sources.adjustment_factor_governance import rebase_legacy_tail

        stats = {"rebased": 0, "historical_skipped": 0, "invalid": 0}
        prepared: List[Dict[str, Any]] = []
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for factor in factors:
            grouped.setdefault(str(factor.get("instrument_id") or ""), []).append(factor)
        async with self.get_async_session() as session:
            for instrument_id, items in grouped.items():
                if not instrument_id:
                    stats["invalid"] += len(items)
                    continue
                latest = (await session.execute(
                    select(AdjustmentFactorDB).where(
                        AdjustmentFactorDB.instrument_id == instrument_id
                    ).order_by(AdjustmentFactorDB.ex_date.desc()).limit(1)
                )).scalar_one_or_none()
                rows, row_stats = rebase_legacy_tail(
                    items,
                    latest_date=latest.ex_date if latest else None,
                    latest_cumulative_factor=(
                        float(latest.cumulative_factor) if latest else 1.0
                    ),
                )
                prepared.extend(rows)
                for key in stats:
                    stats[key] += int(row_stats.get(key, 0))
        return prepared, stats

    async def get_xdxr_pre_close_overrides(
        self,
        instrument_id: str,
        event_dates: List[Union[datetime, date, str]],
    ) -> Dict[date, float]:
        """Resolve local raw prior closes for XDXR factor derivation.

        A suspended same-day placeholder keeps the preceding raw close in
        ``pre_close``. On a normally traded ex-date, ``pre_close`` may instead
        be the ex-right reference price, so the latest earlier trading close
        is used.
        """
        normalized_dates = sorted({
            parsed.date()
            for value in event_dates
            if (parsed := self._coerce_datetime(value)) is not None
        })
        if not instrument_id or not normalized_dates:
            return {}

        try:
            statements = []
            for event_date in normalized_dates:
                event_start = datetime.combine(event_date, datetime.min.time())
                event_end = event_start + timedelta(days=1)
                suspended_pre_close = (
                    select(DailyQuoteDB.pre_close)
                    .where(
                        DailyQuoteDB.instrument_id == instrument_id,
                        DailyQuoteDB.time >= event_start,
                        DailyQuoteDB.time < event_end,
                        DailyQuoteDB.tradestatus != 1,
                        DailyQuoteDB.pre_close > 0,
                    )
                    .order_by(DailyQuoteDB.time.desc())
                    .limit(1)
                    .scalar_subquery()
                )
                prior_trading_close = (
                    select(DailyQuoteDB.close)
                    .where(
                        DailyQuoteDB.instrument_id == instrument_id,
                        DailyQuoteDB.time < event_start,
                        DailyQuoteDB.tradestatus == 1,
                        DailyQuoteDB.close > 0,
                    )
                    .order_by(DailyQuoteDB.time.desc())
                    .limit(1)
                    .scalar_subquery()
                )
                statements.append(select(
                    literal(event_start).label('ex_date'),
                    suspended_pre_close.label('suspended_pre_close'),
                    prior_trading_close.label('prior_trading_close'),
                ))

            stmt = statements[0] if len(statements) == 1 else union_all(*statements)
            async with self.get_async_session() as session:
                rows = (await session.execute(stmt)).mappings().all()

            overrides: Dict[date, float] = {}
            for row in rows:
                event_dt = self._coerce_datetime(row.get('ex_date'))
                pre_close = self._resolve_xdxr_pre_close_candidate(
                    row.get('suspended_pre_close'),
                    row.get('prior_trading_close'),
                )
                if event_dt is not None and pre_close > 0:
                    overrides[event_dt.date()] = pre_close
            return overrides
        except Exception as exc:
            self.db_logger.error(
                "Failed to resolve XDXR pre-close overrides for %s: %s",
                instrument_id,
                exc,
            )
            return {}

    @staticmethod
    def _resolve_xdxr_pre_close_candidate(
        suspended_pre_close: Any,
        prior_trading_close: Any,
    ) -> float:
        """Choose safe local XDXR evidence in financial-semantic order."""
        for candidate in (suspended_pre_close, prior_trading_close):
            try:
                value = float(candidate or 0.0)
            except (TypeError, ValueError):
                continue
            if value > 0:
                return value
        return 0.0

    async def get_tdx_audit_factors(
        self,
        instrument_id: Optional[str] = None,
        start_date: Optional[Union[datetime, date]] = None,
        end_date: Optional[Union[datetime, date]] = None,
        validation_result: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Return a filtered, stable page from the TDX-only audit table."""
        limit = max(1, min(int(limit), 1000))
        offset = max(0, int(offset))
        conditions = []
        if instrument_id:
            conditions.append(AdjustmentFactorTdxDB.instrument_id == instrument_id)
        if start_date:
            start_dt = self._coerce_datetime(start_date)
            if start_dt is not None:
                conditions.append(
                    AdjustmentFactorTdxDB.ex_date >= datetime.combine(
                        start_dt.date(), datetime.min.time()
                    )
                )
        if end_date:
            end_dt = self._coerce_datetime(end_date)
            if end_dt is not None:
                conditions.append(
                    AdjustmentFactorTdxDB.ex_date < datetime.combine(
                        end_dt.date() + timedelta(days=1), datetime.min.time()
                    )
                )
        if validation_result:
            conditions.append(
                AdjustmentFactorTdxDB.validation_result == validation_result
            )

        try:
            async with self.get_async_session() as session:
                count_stmt = select(func.count()).select_from(AdjustmentFactorTdxDB)
                if conditions:
                    count_stmt = count_stmt.where(*conditions)
                total = int((await session.execute(count_stmt)).scalar_one() or 0)

                stmt = select(AdjustmentFactorTdxDB)
                if conditions:
                    stmt = stmt.where(*conditions)
                stmt = (
                    stmt.order_by(
                        AdjustmentFactorTdxDB.instrument_id.asc(),
                        AdjustmentFactorTdxDB.ex_date.asc(),
                        AdjustmentFactorTdxDB.id.asc(),
                    )
                    .offset(offset)
                    .limit(limit)
                )
                rows = (await session.execute(stmt)).scalars().all()

            items = [{
                'instrument_id': row.instrument_id,
                'ex_date': row.ex_date,
                'factor': row.factor,
                'cumulative_factor': row.cumulative_factor,
                'pre_close': row.pre_close,
                'fenhong': row.fenhong,
                'songzhuangu': row.songzhuangu,
                'peigu': row.peigu,
                'peigujia': row.peigujia,
                'validation_result': row.validation_result,
                'ref_factor': row.ref_factor,
                'ref_source': row.ref_source,
                'ratio_diff_pct': row.ratio_diff_pct,
                'conflict_reason': row.conflict_reason,
                'source': row.source,
                'created_at': row.created_at,
                'updated_at': row.updated_at,
            } for row in rows]
            return {
                'items': items,
                'total': total,
                'limit': limit,
                'offset': offset,
                'returned': len(items),
                'has_more': offset + len(items) < total,
            }
        except Exception as exc:
            self.db_logger.error("Failed to query TDX audit factors: %s", exc)
            return {
                'items': [],
                'total': 0,
                'limit': limit,
                'offset': offset,
                'returned': 0,
                'has_more': False,
            }

    async def save_tdx_audit_factors(
        self,
        factors: list[dict[str, Any]],
        *,
        preserve_computed_fields: bool = False,
    ) -> int:
        """保存通达信自研复权因子到审计表 (upsert 语义)

        ★ 写入 adjustment_factors_tdx, 不碰生产表 adjustment_factors!

        Args:
            factors: 因子列表, 每项含:
                instrument_id, ex_date, factor, cumulative_factor,
                pre_close, fenhong, songzhuangu, peigu, peigujia,
                validation_result, ref_factor, ref_source, ratio_diff_pct, source
            preserve_computed_fields: 更新已存在行时只刷新原始 XDXR 字段，
                保留已计算的因子、前收盘和验证结果。用于原始事件历史回补。

        Returns:
            成功保存/更新的记录数
        """
        if not factors:
            return 0

        saved_count = 0
        try:
            async with self.get_async_session() as session:
                for f in factors:
                    try:
                        instrument_id = f.get('instrument_id')
                        ex_date = f.get('ex_date')
                        if not instrument_id or not ex_date:
                            continue

                        # 检查是否已存在
                        from sqlalchemy import select
                        stmt = select(AdjustmentFactorTdxDB).where(
                            AdjustmentFactorTdxDB.instrument_id == instrument_id,
                            AdjustmentFactorTdxDB.ex_date == ex_date
                        )
                        result = await session.execute(stmt)
                        existing = result.scalar_one_or_none()

                        if existing:
                            existing.fenhong = float(f.get('fenhong', 0.0))
                            existing.songzhuangu = float(f.get('songzhuangu', 0.0))
                            existing.peigu = float(f.get('peigu', 0.0))
                            existing.peigujia = float(f.get('peigujia', 0.0))
                            existing.source = f.get('source', 'tdx_xdxr')
                            if not preserve_computed_fields:
                                existing.factor = float(f.get('factor', 1.0))
                                if not f.get('preserve_cumulative_factor'):
                                    existing.cumulative_factor = float(f.get('cumulative_factor', 1.0))
                                existing.pre_close = float(f.get('pre_close', 0.0))
                                existing.validation_result = f.get('validation_result')
                                existing.ref_factor = (
                                    float(f['ref_factor']) if f.get('ref_factor') is not None else None
                                )
                                existing.ref_source = f.get('ref_source')
                                existing.ratio_diff_pct = (
                                    float(f['ratio_diff_pct']) if f.get('ratio_diff_pct') is not None else None
                                )
                                existing.conflict_reason = f.get('conflict_reason')
                        else:
                            new_record = AdjustmentFactorTdxDB(
                                instrument_id=instrument_id,
                                ex_date=ex_date,
                                factor=float(f.get('factor', 1.0)),
                                cumulative_factor=float(f.get('cumulative_factor', 1.0)),
                                pre_close=float(f.get('pre_close', 0.0)),
                                fenhong=float(f.get('fenhong', 0.0)),
                                songzhuangu=float(f.get('songzhuangu', 0.0)),
                                peigu=float(f.get('peigu', 0.0)),
                                peigujia=float(f.get('peigujia', 0.0)),
                                validation_result=f.get('validation_result'),
                                ref_factor=(
                                    float(f['ref_factor'])
                                    if f.get('ref_factor') is not None else None
                                ),
                                ref_source=f.get('ref_source'),
                                ratio_diff_pct=(
                                    float(f['ratio_diff_pct'])
                                    if f.get('ratio_diff_pct') is not None else None
                                ),
                                conflict_reason=f.get('conflict_reason'),
                                source=f.get('source', 'tdx_xdxr'),
                            )
                            session.add(new_record)

                        saved_count += 1
                    except Exception as row_e:
                        self.db_logger.warning(
                            "Failed to save tdx audit factor for %s: %s",
                            f.get('instrument_id'), row_e
                        )
                        continue

                await session.commit()

            self.db_logger.info(
                "Saved %d tdx audit factors to adjustment_factors_tdx", saved_count
            )
            return saved_count

        except Exception as e:
            self.db_logger.error("Failed to save tdx audit factors: %s", e)
            return 0

    async def save_adjustment_factor_observations(self, observations: List[Dict[str, Any]], *, ingestion_run_id: Optional[str] = None) -> Dict[str, int]:
        return await self.factor_observation_repo.save_adjustment_factor_observations(observations=observations, ingestion_run_id=ingestion_run_id)

    async def save_adjustment_factor_provider_snapshot(self, observations: List[Dict[str, Any]], *, instrument_id: str, source: str, source_profile: str, status_source: str, series_version: str, coverage_status: str, start_date: Union[str, date, datetime], end_date: Union[str, date, datetime], ingestion_run_id: str) -> Dict[str, int]:
        return await self.factor_observation_repo.save_adjustment_factor_provider_snapshot(observations=observations, instrument_id=instrument_id, source=source, source_profile=source_profile, status_source=status_source, series_version=series_version, coverage_status=coverage_status, start_date=start_date, end_date=end_date, ingestion_run_id=ingestion_run_id)

    async def replace_adjustment_factor_observations(self, observations: List[Dict[str, Any]], *, instrument_ids: List[str], source: str, source_profile: str, cleanup_source_event_keys: Optional[List[str]] = None, additional_keys: Optional[List[tuple[str, date]]] = None, ingestion_run_id: Optional[str] = None) -> Dict[str, int]:
        return await self.factor_observation_repo.replace_adjustment_factor_observations(observations=observations, instrument_ids=instrument_ids, source=source, source_profile=source_profile, cleanup_source_event_keys=cleanup_source_event_keys, additional_keys=additional_keys, ingestion_run_id=ingestion_run_id)

    async def save_corporate_action_observations(self, observations: List[Dict[str, Any]], *, ingestion_run_id: Optional[str] = None, include_event_keys: bool = False) -> Dict[str, Any]:
        return await self.factor_observation_repo.save_corporate_action_observations(observations=observations, ingestion_run_id=ingestion_run_id, include_event_keys=include_event_keys)

    async def reconcile_corporate_action_observation_snapshot(self, *, instrument_id: str, source: str, source_profile: str, requested_start_date: Union[str, date, datetime], requested_end_date: Union[str, date, datetime], seen_event_keys: List[str], ingestion_run_id: Optional[str]) -> int:
        return await self.factor_observation_repo.reconcile_corporate_action_observation_snapshot(instrument_id=instrument_id, source=source, source_profile=source_profile, requested_start_date=requested_start_date, requested_end_date=requested_end_date, seen_event_keys=seen_event_keys, ingestion_run_id=ingestion_run_id)

    async def upsert_corporate_action_instrument_status(self, row: Dict[str, Any]) -> None:
        return await self.factor_observation_repo.upsert_corporate_action_instrument_status(row=row)

    async def get_corporate_action_observations(self, *, instrument_id: Optional[str] = None, source_event_key: Optional[str] = None, source: Optional[str] = None, source_profile: Optional[str] = None, action_type: Optional[str] = None, quality_status: Optional[str] = None, include_inactive: bool = False, start_date: Optional[date] = None, end_date: Optional[date] = None, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.factor_observation_repo.get_corporate_action_observations(instrument_id=instrument_id, source_event_key=source_event_key, source=source, source_profile=source_profile, action_type=action_type, quality_status=quality_status, include_inactive=include_inactive, start_date=start_date, end_date=end_date, limit=limit, offset=offset)

    async def get_corporate_action_instrument_status_page(self, *, instrument_id: Optional[str] = None, source_profile: Optional[str] = None, coverage_status: Optional[str] = None, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.factor_observation_repo.get_corporate_action_instrument_status_page(instrument_id=instrument_id, source_profile=source_profile, coverage_status=coverage_status, limit=limit, offset=offset)

    async def get_adjustment_factor_observations(self, *, instrument_id: Optional[str] = None, source: Optional[str] = None, source_profile: Optional[str] = None, start_date: Optional[date] = None, end_date: Optional[date] = None, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.factor_observation_repo.get_adjustment_factor_observations(instrument_id=instrument_id, source=source, source_profile=source_profile, start_date=start_date, end_date=end_date, limit=limit, offset=offset)

    async def list_adjustment_factor_observations(self, *, instrument_ids: Optional[List[str]] = None, sources: Optional[List[str]] = None, source_profiles: Optional[List[str]] = None, start_date: Optional[date] = None, end_date: Optional[date] = None) -> List[Dict[str, Any]]:
        return await self.factor_observation_repo.list_adjustment_factor_observations(instrument_ids=instrument_ids, sources=sources, source_profiles=source_profiles, start_date=start_date, end_date=end_date)

    async def get_quote_evidence_for_event_dates(self, event_dates: List[tuple[str, date]], *, effective_end_date: Optional[date] = None, effective_end_dates_by_instrument: Optional[Mapping[str, date]] = None, align_to_next_observed_trade: bool = False) -> List[Dict[str, Any]]:
        return await self.factor_observation_repo.get_quote_evidence_for_event_dates(event_dates=event_dates, effective_end_date=effective_end_date, effective_end_dates_by_instrument=effective_end_dates_by_instrument, align_to_next_observed_trade=align_to_next_observed_trade)

    async def save_corporate_action_effective_date_evidence(self, evidence_rows: List[Dict[str, Any]], *, ingestion_run_id: Optional[str] = None) -> Dict[str, int]:
        return await self.corporate_action_evidence_repo.save_corporate_action_effective_date_evidence(evidence_rows=evidence_rows, ingestion_run_id=ingestion_run_id)

    async def save_corporate_action_document_bundle(self, artifact: Dict[str, Any], pages: List[Dict[str, Any]]) -> Dict[str, Any]:
        return await self.corporate_action_evidence_repo.save_corporate_action_document_bundle(artifact=artifact, pages=pages)

    async def get_corporate_action_document_bundle(self, *, announcement_id: Optional[str] = None, content_hash: Optional[str] = None, source_event_key: Optional[str] = None, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.corporate_action_evidence_repo.get_corporate_action_document_bundle(announcement_id=announcement_id, content_hash=content_hash, source_event_key=source_event_key, limit=limit, offset=offset)

    async def save_corporate_action_llm_analysis(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return await self.corporate_action_evidence_repo.save_corporate_action_llm_analysis(row=row)

    async def get_corporate_action_llm_analyses(self, *, instrument_id: Optional[str] = None, source_event_key: Optional[str] = None, validation_status: Optional[str] = None, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.corporate_action_evidence_repo.get_corporate_action_llm_analyses(instrument_id=instrument_id, source_event_key=source_event_key, validation_status=validation_status, limit=limit, offset=offset)

    async def get_corporate_action_resolved_terms(self, source_event_keys: List[str]) -> Dict[str, Dict[str, Any]]:
        return await self.corporate_action_evidence_repo.get_corporate_action_resolved_terms(source_event_keys=source_event_keys)

    async def get_corporate_action_resolved_terms_page(self, *, instrument_id: Optional[str] = None, source_event_key: Optional[str] = None, active_only: bool = True, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.corporate_action_evidence_repo.get_corporate_action_resolved_terms_page(instrument_id=instrument_id, source_event_key=source_event_key, active_only=active_only, limit=limit, offset=offset)

    async def upsert_corporate_action_resolution_states(self, rows: List[Dict[str, Any]], *, ingestion_run_id: Optional[str] = None) -> Dict[str, int]:
        return await self.corporate_action_evidence_repo.upsert_corporate_action_resolution_states(rows=rows, ingestion_run_id=ingestion_run_id)

    async def get_corporate_action_resolution_states(self, *, instrument_id: Optional[str] = None, source_event_key: Optional[str] = None, resolution_state: Optional[str] = None, is_terminal: Optional[bool] = None, factor_blocking: Optional[bool] = None, next_action: Optional[str] = None, current_only: bool = True, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.corporate_action_evidence_repo.get_corporate_action_resolution_states(instrument_id=instrument_id, source_event_key=source_event_key, resolution_state=resolution_state, is_terminal=is_terminal, factor_blocking=factor_blocking, next_action=next_action, current_only=current_only, limit=limit, offset=offset)

    async def get_corporate_action_effective_date_evidence(self, *, instrument_id: Optional[str] = None, source_event_key: Optional[str] = None, source_profile: Optional[str] = None, evidence_source: Optional[str] = None, resolution_status: Optional[str] = None, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.corporate_action_evidence_repo.get_corporate_action_effective_date_evidence(instrument_id=instrument_id, source_event_key=source_event_key, source_profile=source_profile, evidence_source=evidence_source, resolution_status=resolution_status, limit=limit, offset=offset)

    async def get_resolved_corporate_action_effective_dates(self, source_event_keys: List[str], *, _session: Any = None) -> Dict[str, Dict[str, Any]]:
        return await self.corporate_action_evidence_repo.get_resolved_corporate_action_effective_dates(source_event_keys=source_event_keys, _session=_session)

    async def get_corporate_action_review_queue(self, *, instrument_id: Optional[str] = None, validation_status: Optional[str] = None, review_tier: Optional[str] = None, failed_gate: Optional[str] = None, gate_signature: Optional[str] = None, source_profile: Optional[str] = None, action_type: Optional[str] = None, event_type: Optional[str] = None, reviewed_state: Optional[str] = None, include_machine_rework: bool = False, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.corporate_action_review_repo.get_corporate_action_review_queue(instrument_id=instrument_id, validation_status=validation_status, review_tier=review_tier, failed_gate=failed_gate, gate_signature=gate_signature, source_profile=source_profile, action_type=action_type, event_type=event_type, reviewed_state=reviewed_state, include_machine_rework=include_machine_rework, limit=limit, offset=offset)

    async def save_corporate_action_resolution_review(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return await self.corporate_action_review_repo.save_corporate_action_resolution_review(row=row)

    async def get_corporate_action_resolution_reviews(self, *, source_event_key: Optional[str] = None, decision: Optional[str] = None, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.corporate_action_review_repo.get_corporate_action_resolution_reviews(source_event_key=source_event_key, decision=decision, limit=limit, offset=offset)

    async def save_corporate_action_resolved_terms(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return await self.corporate_action_review_repo.save_corporate_action_resolved_terms(row=row)

    async def save_corporate_action_review_bundle(self, *, review_row: Dict[str, Any], terms_row: Optional[Dict[str, Any]] = None, evidence_row: Optional[Dict[str, Any]] = None, ingestion_run_id: Optional[str] = None, reject_if_prior_event_review: bool = False) -> Dict[str, Any]:
        return await self.corporate_action_review_repo.save_corporate_action_review_bundle(review_row=review_row, terms_row=terms_row, evidence_row=evidence_row, ingestion_run_id=ingestion_run_id, reject_if_prior_event_review=reject_if_prior_event_review)

    async def reset_cninfo_corporate_action_resolution_data(self, *, start_date: date, end_date: date, exchanges: List[str], instrument_ids: Optional[List[str]] = None, source_event_keys: Optional[List[str]] = None, include_unanchored: bool = False, dry_run: bool = True) -> Dict[str, Any]:
        return await self.corporate_action_review_repo.reset_cninfo_corporate_action_resolution_data(start_date=start_date, end_date=end_date, exchanges=exchanges, instrument_ids=instrument_ids, source_event_keys=source_event_keys, include_unanchored=include_unanchored, dry_run=dry_run)

    async def replace_canonical_adjustment_factors(self, rows: List[Dict[str, Any]], *, series_version: str, instrument_ids: Optional[List[str]] = None) -> int:
        return await self.canonical_factor_repo.replace_canonical_adjustment_factors(rows=rows, series_version=series_version, instrument_ids=instrument_ids)

    async def get_canonical_adjustment_factors(self, instrument_id: str, series_version: str, start_date: Optional[datetime] = None, end_date: Optional[datetime] = None) -> List[Dict[str, Any]]:
        return await self.canonical_factor_repo.get_canonical_adjustment_factors(instrument_id=instrument_id, series_version=series_version, start_date=start_date, end_date=end_date)

    async def get_canonical_adjustment_factor_page(self, *, series_version: str, instrument_id: Optional[str] = None, start_date: Optional[date] = None, end_date: Optional[date] = None, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.canonical_factor_repo.get_canonical_adjustment_factor_page(series_version=series_version, instrument_id=instrument_id, start_date=start_date, end_date=end_date, limit=limit, offset=offset)

    async def upsert_adjustment_factor_series_status(self, series_version: str, report: Dict[str, Any]) -> None:
        return await self.canonical_factor_repo.upsert_adjustment_factor_series_status(series_version=series_version, report=report)

    async def replace_adjustment_factor_decisions(self, decisions: Sequence[Mapping[str, Any]], *, series_version: str, instrument_ids: Optional[Sequence[str]] = None) -> int:
        return await self.canonical_factor_repo.replace_adjustment_factor_decisions(decisions=decisions, series_version=series_version, instrument_ids=instrument_ids)

    async def get_adjustment_factor_series_status(self, series_version: str) -> Optional[Dict[str, Any]]:
        return await self.canonical_factor_repo.get_adjustment_factor_series_status(series_version=series_version)

    async def get_adjustment_factor_series_status_light(self, series_version: str) -> Optional[Dict[str, Any]]:
        return await self.canonical_factor_repo.get_adjustment_factor_series_status_light(series_version=series_version)

    async def get_adjustment_factor_series_quality(self, series_version: str) -> Optional[Dict[str, Any]]:
        return await self.canonical_factor_repo.get_adjustment_factor_series_quality(series_version=series_version)

    async def list_adjustment_factor_series_versions(self) -> List[str]:
        return await self.canonical_factor_repo.list_adjustment_factor_series_versions()

    async def get_adjustment_factor_decisions(self, *, series_version: str, instrument_id: str) -> List[Dict[str, Any]]:
        return await self.canonical_factor_repo.get_adjustment_factor_decisions(series_version=series_version, instrument_id=instrument_id)

    async def get_adjustment_factor_decision_page(self, *, series_version: str, instrument_id: Optional[str] = None, confidence: Optional[str] = None, limit: int = 100, offset: int = 0) -> Dict[str, Any]:
        return await self.canonical_factor_repo.get_adjustment_factor_decision_page(series_version=series_version, instrument_id=instrument_id, confidence=confidence, limit=limit, offset=offset)

    async def migrate_adjustment_factor_series_decisions(self, *, series_versions: Sequence[str], dry_run: bool = True, confirm: bool = False) -> Dict[str, Any]:
        return await self.canonical_factor_repo.migrate_adjustment_factor_series_decisions(series_versions=series_versions, dry_run=dry_run, confirm=confirm)

    async def replace_adjustment_factor_instrument_statuses(self, rows: List[Dict[str, Any]], *, series_version: str, instrument_ids: Optional[List[str]] = None) -> int:
        return await self.canonical_factor_repo.replace_adjustment_factor_instrument_statuses(rows=rows, series_version=series_version, instrument_ids=instrument_ids)

    async def get_adjustment_factor_instrument_status(self, instrument_id: str, series_version: str) -> Optional[Dict[str, Any]]:
        return await self.canonical_factor_repo.get_adjustment_factor_instrument_status(instrument_id=instrument_id, series_version=series_version)

    async def list_adjustment_factor_instrument_statuses(self, *, series_version: str, instrument_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        return await self.canonical_factor_repo.list_adjustment_factor_instrument_statuses(series_version=series_version, instrument_ids=instrument_ids)

    async def refresh_adjustment_factor_series_summaries(self, *, series_versions: Sequence[str], dry_run: bool = True, confirm: bool = False) -> Dict[str, Any]:
        return await self.canonical_factor_promotion_repo.refresh_adjustment_factor_series_summaries(series_versions=series_versions, dry_run=dry_run, confirm=confirm)

    async def maintain_adjustment_factor_operational_storage(self, *, active_series_version: str, protected_series_versions: Optional[Sequence[str]] = None, keep_recent_staging: int = 2, keep_recent_benchmarks: int = 5, endpoint_status_retention_days: int = 90, dry_run: bool = True, confirm: bool = False) -> Dict[str, Any]:
        return await self.canonical_factor_promotion_repo.maintain_adjustment_factor_operational_storage(active_series_version=active_series_version, protected_series_versions=protected_series_versions, keep_recent_staging=keep_recent_staging, keep_recent_benchmarks=keep_recent_benchmarks, endpoint_status_retention_days=endpoint_status_retention_days, dry_run=dry_run, confirm=confirm)

    async def inspect_canonical_adjustment_factor_candidate(self, *, staging_series_version: str, target_series_version: str, require_full_market: bool = True) -> Dict[str, Any]:
        return await self.canonical_factor_promotion_repo.inspect_canonical_adjustment_factor_candidate(staging_series_version=staging_series_version, target_series_version=target_series_version, require_full_market=require_full_market)

    async def promote_canonical_adjustment_factor_series(self, *, staging_series_version: str, target_series_version: str, report: Optional[Dict[str, Any]] = None) -> Dict[str, int]:
        return await self.canonical_factor_promotion_repo.promote_canonical_adjustment_factor_series(staging_series_version=staging_series_version, target_series_version=target_series_version, report=report)

    async def merge_canonical_adjustment_factor_subset(self, *, staging_series_version: str, target_series_version: str, expected_instrument_ids: Sequence[str]) -> Dict[str, int]:
        return await self.canonical_factor_promotion_repo.merge_canonical_adjustment_factor_subset(staging_series_version=staging_series_version, target_series_version=target_series_version, expected_instrument_ids=expected_instrument_ids)

    @staticmethod
    async def _load_cninfo_reference_price_keys(
        session: Any,
        rows: List[Any],
    ) -> Dict[tuple[str, date, str], Optional[float]]:
        return await CanonicalFactorRepository._load_cninfo_reference_price_keys(session, rows)

    @staticmethod
    def _is_cninfo_reference_price_row(
        row: Any,
        ref_price_factors: Dict[tuple[str, date, str], Optional[float]],
    ) -> bool:
        return CanonicalFactorRepository._is_cninfo_reference_price_row(row, ref_price_factors)
