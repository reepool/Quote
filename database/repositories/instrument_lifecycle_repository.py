"""Instrument lifecycle, lineage metadata, discrepancy, and ghost-cleanup repository."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Union

from sqlalchemy import func, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

from database.models import DailyQuoteDB, InstrumentDB
from utils.date_utils import get_shanghai_time

from .common import QuoteRepositoryBase
from .quote_maintenance_ops_repository import QuoteMaintenanceOpsRepository


class InstrumentLifecycleRepository(QuoteRepositoryBase):
    """Repository for instrument lifecycle state changes and auxiliary evidence tables."""

    def __init__(
        self,
        db: Any = None,
        session_provider: Optional[Callable[[], Any]] = None,
        sync_session_provider: Optional[Callable[[], Any]] = None,
        db_logger: Any = None,
        config_manager: Any = None,
        maintenance_ops: Optional[QuoteMaintenanceOpsRepository] = None,
    ) -> None:
        super().__init__(
            db=db,
            session_provider=session_provider,
            sync_session_provider=sync_session_provider,
            db_logger=db_logger,
            config_manager=config_manager,
        )
        self._maintenance_ops = (
            maintenance_ops
            if maintenance_ops is not None
            else QuoteMaintenanceOpsRepository(
                db=self.db,
                session_provider=self._session_provider,
                sync_session_provider=self._sync_session_provider,
                db_logger=self.db_logger,
                config_manager=self.config_manager,
            )
        )

    async def execute_read_query(
        self,
        query: str,
        params: Dict[str, Any] = None,
        *,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """Delegate read-only SQL execution for lifecycle evidence lookups."""
        return await self._maintenance_ops.execute_read_query(
            query, params, session=session
        )

    async def mark_instrument_delisted(
        self,
        instrument_id: str,
        *,
        delisted_date: Optional[Union[str, date, datetime]] = None,
        source: str = "cninfo_bse_delisting",
        evidence: Optional[Dict[str, Any]] = None,
        plan_keys: Sequence[str] = (),
        date_correction: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """Mark one instrument as formally delisted using confirmed evidence."""
        from database.instrument_lifecycle import mark_delisted

        return await mark_delisted(
            self,
            instrument_id,
            delisted_date=delisted_date,
            source=source,
            evidence=evidence,
            plan_keys=plan_keys,
            date_correction=date_correction,
        )

    async def load_a_share_delisting_state(
        self,
        exchanges: Sequence[str],
    ) -> Dict[str, Any]:
        """Load production terminal plans; propagate failures instead of returning []."""
        from database.instrument_lifecycle import read_governance_state

        return await read_governance_state(self, exchanges)

    async def mark_instrument_active(
        self,
        instrument_id: str,
        *,
        source: str,
        listed_date: Optional[Union[str, date, datetime]] = None,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """Reactivate one instrument using confirmed official lifecycle evidence."""
        if not instrument_id or not source:
            return False

        parsed_listed_date = None
        if listed_date:
            if isinstance(listed_date, datetime):
                parsed_listed_date = listed_date
            elif isinstance(listed_date, date):
                parsed_listed_date = datetime.combine(listed_date, datetime.min.time())
            elif isinstance(listed_date, str):
                try:
                    parsed_listed_date = datetime.fromisoformat(listed_date[:10])
                except ValueError:
                    parsed_listed_date = None

        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                result = await active_session.execute(
                    select(InstrumentDB).filter(
                        InstrumentDB.instrument_id == instrument_id
                    )
                )
                record = result.scalar_one_or_none()
                if record is None:
                    return False

                record.status = "active"
                record.is_active = True
                record.trading_status = 1
                record.delisted_date = None
                record.source = source
                if parsed_listed_date is not None and record.listed_date is None:
                    record.listed_date = parsed_listed_date
                record.updated_at = get_shanghai_time()
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
                return True
        except Exception as exc:
            self.db_logger.error("Failed to mark %s active: %s", instrument_id, exc)
            return False

    async def mark_instrument_suspended(
        self,
        instrument_id: str,
        *,
        source: str,
        market: Optional[str] = None,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """Mark one instrument suspended using confirmed official lifecycle evidence."""
        if not instrument_id or not source:
            return False
        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                result = await active_session.execute(
                    select(InstrumentDB).filter(
                        InstrumentDB.instrument_id == instrument_id
                    )
                )
                record = result.scalar_one_or_none()
                if record is None:
                    return False

                record.status = "suspended"
                record.is_active = True
                record.trading_status = 0
                record.source = source
                if market:
                    record.market = str(market).strip()
                record.updated_at = get_shanghai_time()
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
                return True
        except Exception as exc:
            self.db_logger.error("Failed to mark %s suspended: %s", instrument_id, exc)
            return False

    async def mark_instrument_untradable(
        self,
        instrument_id: str,
        *,
        source: str,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """Keep a listed HKEX name active but skip daily capture until the window ends."""
        if not instrument_id or not source:
            return False
        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                result = await active_session.execute(
                    select(InstrumentDB).filter(
                        InstrumentDB.instrument_id == instrument_id
                    )
                )
                record = result.scalar_one_or_none()
                if record is None:
                    return False

                record.trading_status = 0
                record.source = source
                record.updated_at = get_shanghai_time()
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
                return True
        except Exception as exc:
            self.db_logger.error("Failed to mark %s untradable: %s", instrument_id, exc)
            return False

    async def mark_index_lifecycle_state(
        self,
        instrument_id: str,
        *,
        lifecycle_state: str,
        source: str,
        effective_date: Optional[Union[str, date, datetime]] = None,
        last_quote_date: Optional[Union[str, date, datetime]] = None,
        session: Optional[AsyncSession] = None,
    ) -> bool:
        """Apply an official index lifecycle state without deleting history."""
        if not instrument_id or not lifecycle_state:
            return False

        excluded_states = {
            "calculation_terminated",
            "inactive",
            "metadata_only",
            "stale_no_quote",
        }

        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                result = await active_session.execute(
                    select(InstrumentDB).filter(
                        InstrumentDB.instrument_id == instrument_id
                    )
                )
                record = result.scalar_one_or_none()
                if record is None:
                    return False
                if getattr(record, "type", None) != "index":
                    self.db_logger.warning(
                        "Skipped non-index lifecycle update for %s: type=%s state=%s",
                        instrument_id,
                        getattr(record, "type", None),
                        lifecycle_state,
                    )
                    return False

                record.status = lifecycle_state
                record.is_active = lifecycle_state not in excluded_states
                record.trading_status = 0 if lifecycle_state in excluded_states else 1
                record.source = source
                if lifecycle_state == "active_quote":
                    record.delisted_date = None
                record.updated_at = get_shanghai_time()
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
                return True
        except Exception as exc:
            self.db_logger.error(
                "Failed to mark index %s lifecycle_state=%s: %s",
                instrument_id,
                lifecycle_state,
                exc,
            )
            return False

    async def mark_instruments_excluded(
        self,
        instrument_ids: List[str],
        *,
        source: str = "hkex_product_scope_exclusion",
        session: Optional[AsyncSession] = None,
    ) -> int:
        """Mark non-research HKEX products unavailable without deleting history."""
        ids = sorted({str(item).strip() for item in instrument_ids or [] if item})
        if not ids:
            return 0

        updated_count = 0
        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                for start in range(0, len(ids), 500):
                    chunk = ids[start:start + 500]
                    result = await active_session.execute(
                        select(InstrumentDB).filter(
                            InstrumentDB.instrument_id.in_(chunk)
                        )
                    )
                    for record in result.scalars().all():
                        changed = (
                            record.status != "excluded"
                            or record.is_active is not False
                            or record.trading_status != 0
                            or record.source != source
                        )
                        record.status = "excluded"
                        record.is_active = False
                        record.trading_status = 0
                        record.source = source
                        record.updated_at = get_shanghai_time()
                        if changed:
                            updated_count += 1
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
                return updated_count
        except Exception as exc:
            self.db_logger.error("Failed to mark excluded instruments: %s", exc)
            return 0

    async def save_instrument_master_metadata_batch(
        self,
        rows: List[Dict[str, Any]],
        *,
        session: Optional[AsyncSession] = None,
    ) -> int:
        """Save auxiliary instrument-master metadata outside the core instruments table."""
        if not rows:
            return 0

        create_sql = text(
            """
            CREATE TABLE IF NOT EXISTS instrument_master_metadata (
                instrument_id TEXT PRIMARY KEY,
                exchange TEXT NOT NULL,
                product_type TEXT,
                research_scope TEXT,
                canonical_instrument_id TEXT,
                is_canonical INTEGER,
                counter_currency TEXT,
                official_lifecycle_source TEXT,
                source_url TEXT,
                raw_snapshot_hash TEXT,
                parser_version TEXT,
                metadata_json TEXT,
                updated_at TEXT NOT NULL
            )
            """
        )
        upsert_sql = text(
            """
            INSERT INTO instrument_master_metadata (
                instrument_id, exchange, product_type, research_scope,
                canonical_instrument_id, is_canonical, counter_currency,
                official_lifecycle_source, source_url, raw_snapshot_hash,
                parser_version, metadata_json, updated_at
            ) VALUES (
                :instrument_id, :exchange, :product_type, :research_scope,
                :canonical_instrument_id, :is_canonical, :counter_currency,
                :official_lifecycle_source, :source_url, :raw_snapshot_hash,
                :parser_version, :metadata_json, :updated_at
            )
            ON CONFLICT(instrument_id) DO UPDATE SET
                exchange=excluded.exchange,
                product_type=excluded.product_type,
                research_scope=excluded.research_scope,
                canonical_instrument_id=excluded.canonical_instrument_id,
                is_canonical=excluded.is_canonical,
                counter_currency=excluded.counter_currency,
                official_lifecycle_source=excluded.official_lifecycle_source,
                source_url=excluded.source_url,
                raw_snapshot_hash=excluded.raw_snapshot_hash,
                parser_version=excluded.parser_version,
                metadata_json=excluded.metadata_json,
                updated_at=excluded.updated_at
            """
        )

        now_text = get_shanghai_time().isoformat()
        saved = 0
        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                await active_session.execute(create_sql)
                existing_metadata: Dict[str, str] = {}
                instrument_ids = sorted(
                    {
                        str(row.get("instrument_id"))
                        for row in rows
                        if row.get("instrument_id")
                    }
                )
                for start in range(0, len(instrument_ids), 500):
                    chunk = instrument_ids[start:start + 500]
                    params = {
                        f"instrument_id_{i}": value for i, value in enumerate(chunk)
                    }
                    placeholders = ", ".join(f":{key}" for key in params)
                    result = await active_session.execute(
                        text(
                            "SELECT instrument_id, metadata_json "
                            "FROM instrument_master_metadata "
                            f"WHERE instrument_id IN ({placeholders})"
                        ),
                        params,
                    )
                    existing_metadata.update(
                        {
                            str(item["instrument_id"]): item["metadata_json"]
                            for item in result.mappings().all()
                        }
                    )
                for row in rows:
                    instrument_id = row.get("instrument_id")
                    if not instrument_id:
                        continue
                    persisted_row = self._preserve_reviewed_lineage_metadata(
                        existing_metadata.get(str(instrument_id)),
                        row,
                    )
                    await active_session.execute(
                        upsert_sql,
                        {
                            "instrument_id": instrument_id,
                            "exchange": persisted_row.get("exchange") or "HKEX",
                            "product_type": persisted_row.get("product_type"),
                            "research_scope": persisted_row.get("research_scope"),
                            "canonical_instrument_id": persisted_row.get(
                                "canonical_instrument_id"
                            ),
                            "is_canonical": (
                                1 if persisted_row.get("is_canonical") else 0
                            ),
                            "counter_currency": (
                                persisted_row.get("counter_currency")
                                or persisted_row.get("currency")
                            ),
                            "official_lifecycle_source": persisted_row.get(
                                "official_lifecycle_source"
                            ),
                            "source_url": persisted_row.get("source_url"),
                            "raw_snapshot_hash": persisted_row.get("raw_snapshot_hash"),
                            "parser_version": persisted_row.get("parser_version"),
                            "metadata_json": json.dumps(
                                persisted_row, ensure_ascii=False, default=str
                            ),
                            "updated_at": now_text,
                        },
                    )
                    saved += 1
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
            return saved
        except Exception as exc:
            self.db_logger.error(
                "Failed to save instrument master metadata batch: %s", exc
            )
            return 0

    async def get_instrument_master_listing_date_reviews(
        self,
        instrument_ids: Sequence[str],
    ) -> Dict[str, Dict[str, Any]]:
        """Load human-reviewed listing-date discrepancies for exact securities."""
        from database.instrument_lifecycle import read_listing_date_reviews

        return await read_listing_date_reviews(self, instrument_ids)

    async def get_instrument_master_lineage_metadata(
        self,
        instrument_ids: Sequence[str],
        *,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Dict[str, Any]]:
        """Load reviewed A-share lineage metadata for exact instruments."""
        normalized_ids = sorted(
            {str(item).strip() for item in instrument_ids if str(item).strip()}
        )
        if not normalized_ids:
            return {}
        rows: List[Dict[str, Any]] = []
        try:
            for offset in range(0, len(normalized_ids), 400):
                chunk = normalized_ids[offset:offset + 400]
                placeholders = ", ".join(
                    f":lineage_instrument_{index}" for index in range(len(chunk))
                )
                params = {
                    f"lineage_instrument_{index}": instrument_id
                    for index, instrument_id in enumerate(chunk)
                }
                rows.extend(
                    await self.execute_read_query(
                        f"""
                        SELECT instrument_id, metadata_json
                        FROM instrument_master_metadata
                        WHERE instrument_id IN ({placeholders})
                        """,
                        params,
                        session=session,
                    )
                )
        except Exception as exc:
            self.db_logger.warning(
                "Failed to load instrument lineage metadata: %s", exc
            )
            return {}
        result: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            instrument_id = str(row.get("instrument_id") or "").strip()
            try:
                payload = json.loads(row.get("metadata_json") or "{}")
            except (TypeError, json.JSONDecodeError):
                continue
            metadata = (
                payload.get("metadata") if isinstance(payload, Mapping) else None
            )
            lineage = (
                metadata.get("a_share_code_lineage")
                if isinstance(metadata, Mapping)
                else None
            )
            if instrument_id and isinstance(lineage, Mapping):
                result[instrument_id] = dict(lineage)
        return result

    @staticmethod
    def _preserve_reviewed_lineage_metadata(
        existing_metadata_json: Optional[str],
        incoming_row: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Keep reviewed lifecycle metadata across routine master refreshes."""
        result = dict(incoming_row)
        raw_incoming_metadata = result.get("metadata")
        incoming_metadata = (
            dict(raw_incoming_metadata)
            if isinstance(raw_incoming_metadata, dict)
            else {}
        )
        if not existing_metadata_json:
            result["metadata"] = incoming_metadata
            return result
        try:
            existing_payload = json.loads(existing_metadata_json)
        except (TypeError, json.JSONDecodeError):
            result["metadata"] = incoming_metadata
            return result
        existing_metadata = (
            existing_payload.get("metadata")
            if isinstance(existing_payload, dict)
            else None
        )
        if isinstance(existing_metadata, dict):
            for key in (
                "a_share_code_lineage",
                "a_share_terminal_evidence",
                "a_share_listing_date_review",
            ):
                if key in existing_metadata and (
                    key == "a_share_terminal_evidence"
                    or key not in incoming_metadata
                ):
                    incoming_metadata[key] = existing_metadata[key]
        result["metadata"] = incoming_metadata
        return result

    async def save_instrument_master_discrepancies(
        self,
        rows: List[Dict[str, Any]],
        *,
        exchange: str,
        run_id: str,
        session: Optional[AsyncSession] = None,
    ) -> int:
        """Persist review-required instrument-master discrepancies."""
        if not rows:
            return 0

        create_sql = text(
            """
            CREATE TABLE IF NOT EXISTS instrument_master_discrepancies (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                exchange TEXT NOT NULL,
                instrument_id TEXT,
                reason TEXT,
                payload_json TEXT,
                created_at TEXT NOT NULL
            )
            """
        )
        insert_sql = text(
            """
            INSERT INTO instrument_master_discrepancies (
                run_id, exchange, instrument_id, reason, payload_json, created_at
            ) VALUES (
                :run_id, :exchange, :instrument_id, :reason, :payload_json, :created_at
            )
            """
        )
        now_text = get_shanghai_time().isoformat()
        saved = 0
        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                await active_session.execute(create_sql)
                for row in rows:
                    await active_session.execute(
                        insert_sql,
                        {
                            "run_id": run_id,
                            "exchange": exchange,
                            "instrument_id": row.get("instrument_id"),
                            "reason": row.get("reason"),
                            "payload_json": json.dumps(
                                row, ensure_ascii=False, default=str
                            ),
                            "created_at": now_text,
                        },
                    )
                    saved += 1
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
            return saved
        except Exception as exc:
            self.db_logger.error(
                "Failed to save instrument master discrepancies: %s", exc
            )
            return 0

    async def save_index_lifecycle_evidence(
        self,
        rows: List[Dict[str, Any]],
        *,
        session: Optional[AsyncSession] = None,
    ) -> int:
        """Persist official index lifecycle evidence with audit lineage."""
        if not rows:
            return 0

        create_sql = text(
            """
            CREATE TABLE IF NOT EXISTS index_lifecycle_evidence (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                instrument_id TEXT NOT NULL,
                symbol TEXT,
                exchange TEXT,
                lifecycle_state TEXT NOT NULL,
                event_type TEXT,
                effective_date TEXT,
                last_quote_date TEXT,
                announcement_date TEXT,
                announcement_title TEXT,
                evidence_url TEXT,
                matched_code TEXT,
                confidence TEXT,
                source TEXT,
                parser_version TEXT,
                raw_snapshot_hash TEXT,
                diagnostics_json TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(instrument_id, lifecycle_state, event_type, evidence_url, confidence)
            )
            """
        )
        upsert_sql = text(
            """
            INSERT INTO index_lifecycle_evidence (
                instrument_id, symbol, exchange, lifecycle_state, event_type,
                effective_date, last_quote_date, announcement_date,
                announcement_title, evidence_url, matched_code, confidence,
                source, parser_version, raw_snapshot_hash, diagnostics_json,
                created_at, updated_at
            ) VALUES (
                :instrument_id, :symbol, :exchange, :lifecycle_state, :event_type,
                :effective_date, :last_quote_date, :announcement_date,
                :announcement_title, :evidence_url, :matched_code, :confidence,
                :source, :parser_version, :raw_snapshot_hash, :diagnostics_json,
                :created_at, :updated_at
            )
            ON CONFLICT(instrument_id, lifecycle_state, event_type, evidence_url, confidence)
            DO UPDATE SET
                symbol=excluded.symbol,
                exchange=excluded.exchange,
                effective_date=excluded.effective_date,
                last_quote_date=excluded.last_quote_date,
                announcement_date=excluded.announcement_date,
                announcement_title=excluded.announcement_title,
                matched_code=excluded.matched_code,
                source=excluded.source,
                parser_version=excluded.parser_version,
                raw_snapshot_hash=excluded.raw_snapshot_hash,
                diagnostics_json=excluded.diagnostics_json,
                updated_at=excluded.updated_at
            """
        )

        def _date_text(value: Any) -> Optional[str]:
            if value is None:
                return None
            if isinstance(value, datetime):
                return value.date().isoformat()
            if isinstance(value, date):
                return value.isoformat()
            text_value = str(value).strip()
            return text_value[:10] if text_value else None

        now_text = get_shanghai_time().isoformat()
        saved = 0
        try:
            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                await active_session.execute(create_sql)
                for row in rows:
                    instrument_id = row.get("instrument_id")
                    lifecycle_state = row.get("lifecycle_state")
                    if not instrument_id or not lifecycle_state:
                        continue
                    await active_session.execute(
                        upsert_sql,
                        {
                            "instrument_id": instrument_id,
                            "symbol": row.get("symbol"),
                            "exchange": row.get("exchange"),
                            "lifecycle_state": lifecycle_state,
                            "event_type": row.get("event_type") or lifecycle_state,
                            "effective_date": _date_text(row.get("effective_date")),
                            "last_quote_date": _date_text(row.get("last_quote_date")),
                            "announcement_date": _date_text(
                                row.get("announcement_date")
                            ),
                            "announcement_title": row.get("announcement_title"),
                            "evidence_url": row.get("evidence_url"),
                            "matched_code": row.get("matched_code"),
                            "confidence": row.get("confidence") or "unknown",
                            "source": row.get("source"),
                            "parser_version": row.get("parser_version"),
                            "raw_snapshot_hash": row.get("raw_snapshot_hash"),
                            "diagnostics_json": json.dumps(
                                row.get("diagnostics") or row,
                                ensure_ascii=False,
                                default=str,
                            ),
                            "created_at": now_text,
                            "updated_at": now_text,
                        },
                    )
                    saved += 1
                if owns_session:
                    await active_session.commit()
                else:
                    await active_session.flush()
            return saved
        except Exception as exc:
            self.db_logger.error("Failed to save index lifecycle evidence: %s", exc)
            return 0

    async def get_index_lifecycle_evidence(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        states: Optional[List[str]] = None,
        session: Optional[AsyncSession] = None,
    ) -> List[Dict[str, Any]]:
        """Read persisted official index lifecycle evidence."""
        clauses = ["1=1"]
        params: Dict[str, Any] = {}
        if exchanges:
            placeholders = []
            for idx, exchange in enumerate(exchanges):
                key = f"exchange_{idx}"
                placeholders.append(f":{key}")
                params[key] = exchange
            clauses.append(f"exchange IN ({','.join(placeholders)})")
        if states:
            placeholders = []
            for idx, state in enumerate(states):
                key = f"state_{idx}"
                placeholders.append(f":{key}")
                params[key] = state
            clauses.append(f"lifecycle_state IN ({','.join(placeholders)})")

        table_exists = await self.execute_read_query(
            """
            SELECT name
            FROM sqlite_master
            WHERE type = 'table' AND name = 'index_lifecycle_evidence'
            """,
            session=session,
        )
        if not table_exists:
            return []

        return await self.execute_read_query(
            f"""
            SELECT *
            FROM index_lifecycle_evidence
            WHERE {' AND '.join(clauses)}
            ORDER BY updated_at DESC, id DESC
            """,
            params,
            session=session,
        )

    async def cleanup_ghost_instruments(
        self,
        grace_days: int,
        zombie_grace_days: int = 180,
        *,
        session: Optional[AsyncSession] = None,
    ) -> int:
        """清理由于数据源脏数据引入的长期无交易记录的幽灵股与僵尸股。"""
        try:
            now = get_shanghai_time()
            cutoff_date = now - timedelta(days=grace_days)
            zombie_cutoff = now - timedelta(days=zombie_grace_days)

            async with self._session_context(session) as (
                active_session,
                owns_session,
            ):
                stmt_active_with_no_data = select(InstrumentDB).filter(
                    InstrumentDB.is_active == True,  # noqa: E712
                    InstrumentDB.created_at < cutoff_date,
                    ~InstrumentDB.instrument_id.in_(
                        select(DailyQuoteDB.instrument_id).distinct()
                    ),
                )
                result = await active_session.execute(stmt_active_with_no_data)
                ghosts = result.scalars().all()

                ghost_count = len(ghosts)
                if ghost_count > 0:
                    for ghost in ghosts:
                        ghost.is_active = False
                        ghost.status = "auto_deactivated_no_data"
                        ghost.updated_at = get_shanghai_time()

                    if owns_session:
                        await active_session.commit()
                    else:
                        await active_session.flush()
                    self.db_logger.info(
                        f"Successfully auto-deactivated {ghost_count} ghost "
                        f"instruments (grace_days={grace_days})."
                    )
                else:
                    self.db_logger.debug("No ghost instruments found to cleanup.")

                stmt_zombies = select(InstrumentDB).filter(
                    InstrumentDB.is_active == True,  # noqa: E712
                    InstrumentDB.instrument_id.in_(
                        select(DailyQuoteDB.instrument_id)
                        .group_by(DailyQuoteDB.instrument_id)
                        .having(func.max(DailyQuoteDB.time) < zombie_cutoff)
                    ),
                )
                zombie_result = await active_session.execute(stmt_zombies)
                zombies = zombie_result.scalars().all()

                zombie_count = len(zombies)
                if zombie_count > 0:
                    for zombie in zombies:
                        zombie.is_active = False
                        zombie.status = "auto_deactivated_zombie"
                        zombie.updated_at = get_shanghai_time()

                    if owns_session:
                        await active_session.commit()
                    else:
                        await active_session.flush()
                    self.db_logger.info(
                        f"Successfully auto-deactivated {zombie_count} zombie "
                        f"instruments (zombie_grace_days={zombie_grace_days})."
                    )

                return ghost_count + zombie_count
        except Exception as e:
            self.db_logger.error(f"Failed to run cleanup_ghost_instruments: {e}")
            return 0
