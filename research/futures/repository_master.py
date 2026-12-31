"""Futures SQLite master-data, discovery, contracts, and series repository mixin."""

from __future__ import annotations

import sqlite3

from typing import (
    Any,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
)

from research.futures.models import (
    FuturesCategory,
    FuturesContinuousMapping,
    FuturesContract,
    FuturesInstrument,
    FuturesMasterDiscoveryCandidate,
    FuturesSeries,
    FuturesSourceManifest,
)
from research.futures.policies import (
    _contract_spec_metadata,
    _date_key,
    _date_key_or_none,
    _float_or_none,
    _json_dumps,
    _json_loads,
    _metadata_with_governed_lifecycle,
    _row_to_dict,
    make_futures_series_id,
)
from utils.date_utils import get_shanghai_time


class FuturesStorageMasterMixin:
    """CRUD operations for categories, instruments, series, contracts, discoveries, manifests, and continuous mappings."""

    def upsert_categories(self, categories: Sequence[FuturesCategory]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in categories:
                conn.execute(
                    """
                    INSERT INTO futures_instrument_categories (
                        category, name, parent_category, active, metadata_json,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(category) DO UPDATE SET
                        name=excluded.name,
                        parent_category=excluded.parent_category,
                        active=excluded.active,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.category,
                        item.name,
                        item.parent_category,
                        1 if item.active else 0,
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
        return len(categories)

    def upsert_instruments_and_series(
        self,
        instruments: Sequence[FuturesInstrument],
        series: Sequence[FuturesSeries],
    ) -> Dict[str, int]:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in instruments:
                conn.execute(
                    """
                    INSERT INTO futures_instruments (
                        instrument_id, symbol, name, exchange, category, currency,
                        unit, priority, active, source_profiles_json, metadata_json,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(instrument_id) DO UPDATE SET
                        symbol=excluded.symbol,
                        name=excluded.name,
                        exchange=excluded.exchange,
                        category=excluded.category,
                        currency=excluded.currency,
                        unit=excluded.unit,
                        priority=excluded.priority,
                        active=excluded.active,
                        source_profiles_json=excluded.source_profiles_json,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.instrument_id,
                        item.symbol,
                        item.name,
                        item.exchange,
                        item.category,
                        item.currency,
                        item.unit,
                        item.priority,
                        1 if item.active else 0,
                        _json_dumps(item.source_profiles),
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
            for item in series:
                conn.execute(
                    """
                    INSERT INTO futures_series (
                        series_id, instrument_id, symbol, series_type, source_profile,
                        source, source_mode, source_interface, construction_method,
                        currency, unit, priority, active, metadata_json,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(series_id) DO UPDATE SET
                        instrument_id=excluded.instrument_id,
                        symbol=excluded.symbol,
                        series_type=excluded.series_type,
                        source_profile=excluded.source_profile,
                        source=excluded.source,
                        source_mode=excluded.source_mode,
                        source_interface=excluded.source_interface,
                        construction_method=excluded.construction_method,
                        currency=excluded.currency,
                        unit=excluded.unit,
                        priority=excluded.priority,
                        active=excluded.active,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.series_id,
                        item.instrument_id,
                        item.symbol,
                        item.series_type,
                        item.source_profile,
                        item.source,
                        item.source_mode,
                        item.source_interface,
                        item.construction_method,
                        item.currency,
                        item.unit,
                        item.priority,
                        1 if item.active else 0,
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
        return {"instruments": len(instruments), "series": len(series)}

    def upsert_contracts(self, contracts: Sequence[FuturesContract]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in contracts:
                existing = conn.execute(
                    "SELECT metadata_json FROM futures_contracts WHERE contract_id = ?",
                    (item.contract_id,),
                ).fetchone()
                metadata = self._merge_contract_metadata(
                    _json_loads(existing["metadata_json"], {}) if existing else {},
                    item.metadata,
                )
                conn.execute(
                    """
                    INSERT INTO futures_contracts (
                        contract_id, instrument_id, exchange, exchange_contract_code,
                        contract_month, listed_date, last_trade_date, delivery_month,
                        contract_multiplier, tick_size, currency, unit, active,
                        source, quality_flag, metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(contract_id) DO UPDATE SET
                        instrument_id=excluded.instrument_id,
                        exchange=excluded.exchange,
                        exchange_contract_code=excluded.exchange_contract_code,
                        contract_month=excluded.contract_month,
                        listed_date=COALESCE(excluded.listed_date, futures_contracts.listed_date),
                        last_trade_date=COALESCE(excluded.last_trade_date, futures_contracts.last_trade_date),
                        delivery_month=excluded.delivery_month,
                        contract_multiplier=COALESCE(excluded.contract_multiplier, futures_contracts.contract_multiplier),
                        tick_size=COALESCE(excluded.tick_size, futures_contracts.tick_size),
                        currency=excluded.currency,
                        unit=excluded.unit,
                        active=excluded.active,
                        source=excluded.source,
                        quality_flag=excluded.quality_flag,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.contract_id,
                        item.instrument_id,
                        item.exchange,
                        item.exchange_contract_code,
                        item.contract_month,
                        item.listed_date,
                        item.last_trade_date,
                        item.delivery_month,
                        item.contract_multiplier,
                        item.tick_size,
                        item.currency,
                        item.unit,
                        1 if item.active else 0,
                        item.source,
                        item.quality_flag,
                        _json_dumps(metadata),
                        now,
                        now,
                    ),
                )
        return len(contracts)

    @staticmethod
    def _merge_contract_metadata(
        existing: Mapping[str, Any],
        incoming: Mapping[str, Any],
    ) -> Dict[str, Any]:
        """Merge contract metadata without losing governance observation windows."""
        merged: Dict[str, Any] = {**dict(existing or {}), **dict(incoming or {})}
        existing_first = _date_key_or_none((existing or {}).get("first_observed_trade_date"))
        incoming_first = _date_key_or_none((incoming or {}).get("first_observed_trade_date"))
        if existing_first and incoming_first:
            merged["first_observed_trade_date"] = min(existing_first, incoming_first)
        elif existing_first or incoming_first:
            merged["first_observed_trade_date"] = existing_first or incoming_first
        existing_last = _date_key_or_none((existing or {}).get("last_observed_trade_date"))
        incoming_last = _date_key_or_none((incoming or {}).get("last_observed_trade_date"))
        if existing_last and incoming_last:
            merged["last_observed_trade_date"] = max(existing_last, incoming_last)
        elif existing_last or incoming_last:
            merged["last_observed_trade_date"] = existing_last or incoming_last
        observed_dates = sorted(
            {
                date_key
                for date_key in (
                    _date_key_or_none(item)
                    for item in list((existing or {}).get("observed_trade_dates") or [])
                    + list((incoming or {}).get("observed_trade_dates") or [])
                )
                if date_key
            }
        )
        if observed_dates:
            merged["observed_trade_dates"] = observed_dates
        existing_warnings = list((existing or {}).get("warnings") or [])
        incoming_warnings = list((incoming or {}).get("warnings") or [])
        warnings = list(dict.fromkeys([str(item) for item in existing_warnings + incoming_warnings if str(item)]))
        if warnings:
            merged["warnings"] = warnings
        return merged

    def upsert_master_discoveries(self, candidates: Sequence[FuturesMasterDiscoveryCandidate]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in candidates:
                existing = conn.execute(
                    "SELECT * FROM futures_master_discoveries WHERE discovery_id = ?",
                    (item.discovery_id,),
                ).fetchone()
                first_seen = item.first_seen_trade_date
                last_seen = item.last_seen_trade_date
                observed_contracts = list(dict.fromkeys(item.observed_contracts or []))
                evidence = dict(item.evidence or {})
                metadata = dict(item.metadata or {})
                created_at = now
                if existing:
                    existing_payload = self._master_discovery_payload(existing)
                    created_at = str(existing_payload.get("created_at") or now)
                    existing_contracts = list(existing_payload.get("observed_contracts") or [])
                    observed_contracts = list(dict.fromkeys(existing_contracts + observed_contracts))[:200]
                    existing_first = existing_payload.get("first_seen_trade_date")
                    existing_last = existing_payload.get("last_seen_trade_date")
                    if existing_first and first_seen:
                        first_seen = min(str(existing_first), str(first_seen))
                    else:
                        first_seen = first_seen or existing_first
                    if existing_last and last_seen:
                        last_seen = max(str(existing_last), str(last_seen))
                    else:
                        last_seen = last_seen or existing_last
                    evidence = {**dict(existing_payload.get("evidence") or {}), **evidence}
                    metadata = {**dict(existing_payload.get("metadata") or {}), **metadata}
                    if existing_payload.get("quality_flag") in {"promoted", "rejected"}:
                        quality_flag = str(existing_payload.get("quality_flag"))
                        review_status = str(existing_payload.get("review_status") or item.review_status)
                    else:
                        conflict_fields = []
                        for field_name in (
                            "candidate_instrument_id",
                            "candidate_name",
                            "candidate_category",
                            "candidate_currency",
                            "candidate_unit",
                        ):
                            existing_value = str(existing_payload.get(field_name) or "")
                            incoming_value = str(getattr(item, field_name) or "")
                            if existing_value and incoming_value and existing_value != incoming_value:
                                conflict_fields.append(field_name)
                        if conflict_fields:
                            quality_flag = "conflict"
                            review_status = "pending"
                            evidence = {
                                **evidence,
                                "conflict_fields": conflict_fields,
                                "conflict_existing_snapshot": {
                                    field_name: existing_payload.get(field_name)
                                    for field_name in conflict_fields
                                },
                            }
                        else:
                            quality_flag = item.quality_flag
                            review_status = item.review_status
                else:
                    quality_flag = item.quality_flag
                    review_status = item.review_status
                conn.execute(
                    """
                    INSERT INTO futures_master_discoveries (
                        discovery_id, exchange, variety_symbol, candidate_instrument_id,
                        candidate_series_id, candidate_name, candidate_category,
                        candidate_currency, candidate_unit, contract_multiplier,
                        tick_size, first_seen_trade_date, last_seen_trade_date,
                        observed_contracts_json, evidence_json, confidence_score,
                        quality_flag, review_status, reviewer, review_notes,
                        active, metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(discovery_id) DO UPDATE SET
                        exchange=excluded.exchange,
                        variety_symbol=excluded.variety_symbol,
                        candidate_instrument_id=excluded.candidate_instrument_id,
                        candidate_series_id=excluded.candidate_series_id,
                        candidate_name=excluded.candidate_name,
                        candidate_category=excluded.candidate_category,
                        candidate_currency=excluded.candidate_currency,
                        candidate_unit=excluded.candidate_unit,
                        contract_multiplier=COALESCE(excluded.contract_multiplier, futures_master_discoveries.contract_multiplier),
                        tick_size=COALESCE(excluded.tick_size, futures_master_discoveries.tick_size),
                        first_seen_trade_date=excluded.first_seen_trade_date,
                        last_seen_trade_date=excluded.last_seen_trade_date,
                        observed_contracts_json=excluded.observed_contracts_json,
                        evidence_json=excluded.evidence_json,
                        confidence_score=excluded.confidence_score,
                        quality_flag=excluded.quality_flag,
                        review_status=excluded.review_status,
                        reviewer=COALESCE(NULLIF(excluded.reviewer, ''), futures_master_discoveries.reviewer),
                        review_notes=COALESCE(NULLIF(excluded.review_notes, ''), futures_master_discoveries.review_notes),
                        active=excluded.active,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.discovery_id,
                        item.exchange.upper(),
                        item.variety_symbol.upper(),
                        item.candidate_instrument_id,
                        item.candidate_series_id,
                        item.candidate_name,
                        item.candidate_category,
                        item.candidate_currency,
                        item.candidate_unit,
                        item.contract_multiplier,
                        item.tick_size,
                        first_seen,
                        last_seen,
                        _json_dumps(observed_contracts),
                        _json_dumps(evidence),
                        float(item.confidence_score or 0.0),
                        quality_flag,
                        review_status,
                        item.reviewer,
                        item.review_notes,
                        1 if item.active else 0,
                        _json_dumps(metadata),
                        created_at,
                        now,
                    ),
                )
        return len(candidates)

    def list_master_discoveries(
        self,
        *,
        exchange: Optional[str] = None,
        variety_symbol: Optional[str] = None,
        review_status: Optional[str] = None,
        quality_flag: Optional[str] = None,
        active_only: bool = True,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if exchange:
            clauses.append("exchange = ?")
            params.append(str(exchange).upper())
        if variety_symbol:
            clauses.append("variety_symbol = ?")
            params.append(str(variety_symbol).upper())
        if review_status:
            clauses.append("review_status = ?")
            params.append(review_status)
        if quality_flag:
            clauses.append("quality_flag = ?")
            params.append(quality_flag)
        if active_only:
            clauses.append("active = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM futures_master_discoveries
                {where}
                ORDER BY exchange, variety_symbol
                """,
                params,
            ).fetchall()
        return [self._master_discovery_payload(row) for row in rows]

    def update_master_discovery_review(
        self,
        discovery_id: str,
        *,
        review_status: str,
        reviewer: str = "",
        review_notes: str = "",
        quality_flag: Optional[str] = None,
    ) -> int:
        now = get_shanghai_time().isoformat()
        assignments = [
            "review_status = ?",
            "reviewer = ?",
            "review_notes = ?",
            "updated_at = ?",
        ]
        params: List[Any] = [review_status, reviewer, review_notes, now]
        if quality_flag:
            assignments.insert(0, "quality_flag = ?")
            params.insert(0, quality_flag)
        params.append(discovery_id)
        with self.get_connection() as conn:
            cur = conn.execute(
                f"UPDATE futures_master_discoveries SET {', '.join(assignments)} WHERE discovery_id = ?",
                params,
            )
        return int(cur.rowcount or 0)

    def promote_master_discovery(self, discovery_id: str) -> Dict[str, Any]:
        rows = self.list_master_discoveries(active_only=False)
        candidate = next((item for item in rows if item.get("discovery_id") == discovery_id), None)
        if not candidate:
            return {"status": "not_found", "discovery_id": discovery_id}
        missing = [
            field_name for field_name in (
                "candidate_instrument_id",
                "variety_symbol",
                "candidate_name",
                "exchange",
                "candidate_category",
                "candidate_currency",
                "candidate_unit",
            )
            if not candidate.get(field_name)
        ]
        if missing:
            return {"status": "blocked", "discovery_id": discovery_id, "missing_fields": missing}
        contract_spec = _contract_spec_metadata(
            contract_multiplier=_float_or_none(candidate.get("contract_multiplier")),
            tick_size=_float_or_none(candidate.get("tick_size")),
            source=str(((candidate.get("evidence") or {}).get("metadata_source") if isinstance(candidate.get("evidence"), Mapping) else "") or "master_discovery_evidence"),
            quality_flag=str(candidate.get("quality_flag") or ""),
        )
        metadata = {
            "master_discovery_id": discovery_id,
            "master_discovery_quality": candidate.get("quality_flag"),
            "master_discovery_first_seen_trade_date": candidate.get("first_seen_trade_date"),
            "master_discovery_last_seen_trade_date": candidate.get("last_seen_trade_date"),
            "master_discovery_evidence": candidate.get("evidence") or {},
        }
        if contract_spec:
            metadata["contract_spec"] = contract_spec
        instrument = FuturesInstrument(
            instrument_id=str(candidate["candidate_instrument_id"]),
            symbol=str(candidate["variety_symbol"]),
            name=str(candidate["candidate_name"]),
            exchange=str(candidate["exchange"]).upper(),
            category=str(candidate["candidate_category"]),
            currency=str(candidate["candidate_currency"]),
            unit=str(candidate["candidate_unit"]),
            priority="P0",
            active=True,
            source_profiles=["exchange_official", "akshare_futures"],
            metadata=_metadata_with_governed_lifecycle(metadata),
        )
        series = FuturesSeries(
            series_id=str(candidate.get("candidate_series_id") or make_futures_series_id(instrument.instrument_id)),
            instrument_id=instrument.instrument_id,
            symbol=f"{instrument.symbol}0",
            series_type="main_continuous",
            source_profile="akshare_futures",
            source="akshare",
            source_mode="direct",
            source_interface="futures_zh_daily_sina",
            construction_method="source_native",
            currency=instrument.currency,
            unit=instrument.unit,
            priority="P0",
            active=True,
            metadata={"master_discovery_id": discovery_id},
        )
        write_result = self.upsert_instruments_and_series([instrument], [series])
        self.update_master_discovery_review(
            discovery_id,
            review_status="auto_promoted" if candidate.get("review_status") != "approved" else "approved",
            quality_flag="promoted",
            reviewer=str(candidate.get("reviewer") or "system"),
            review_notes=str(candidate.get("review_notes") or "promoted through futures master discovery governance"),
        )
        return {
            "status": "success",
            "discovery_id": discovery_id,
            "instrument_id": instrument.instrument_id,
            "series_id": series.series_id,
            "write_result": write_result,
        }

    def upsert_continuous_mappings(self, mappings: Sequence[FuturesContinuousMapping]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in mappings:
                conn.execute(
                    """
                    INSERT INTO futures_continuous_mapping (
                        series_id, trade_date, contract_id, exchange_contract_code,
                        instrument_id, construction_method, construction_version,
                        selection_open_interest, selection_volume, source_profile,
                        quality_flag, metadata_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(series_id, trade_date, construction_version) DO UPDATE SET
                        contract_id=excluded.contract_id,
                        exchange_contract_code=excluded.exchange_contract_code,
                        instrument_id=excluded.instrument_id,
                        construction_method=excluded.construction_method,
                        selection_open_interest=excluded.selection_open_interest,
                        selection_volume=excluded.selection_volume,
                        source_profile=excluded.source_profile,
                        quality_flag=excluded.quality_flag,
                        metadata_json=excluded.metadata_json,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.series_id,
                        item.trade_date,
                        item.contract_id,
                        item.exchange_contract_code,
                        item.instrument_id,
                        item.construction_method,
                        item.construction_version,
                        item.selection_open_interest,
                        item.selection_volume,
                        item.source_profile,
                        item.quality_flag,
                        _json_dumps(item.metadata),
                        now,
                        now,
                    ),
                )
        return len(mappings)

    def upsert_source_manifests(self, manifests: Sequence[FuturesSourceManifest]) -> int:
        now = get_shanghai_time().isoformat()
        with self.get_connection() as conn:
            for item in manifests:
                conn.execute(
                    """
                    INSERT INTO futures_source_manifests (
                        manifest_id, source_profile, source, source_mode,
                        source_interface, role, priority, enabled,
                        coverage_target_years, history_policy, rate_limit_json,
                        metadata_json, notes, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(manifest_id) DO UPDATE SET
                        source_profile=excluded.source_profile,
                        source=excluded.source,
                        source_mode=excluded.source_mode,
                        source_interface=excluded.source_interface,
                        role=excluded.role,
                        priority=excluded.priority,
                        enabled=excluded.enabled,
                        coverage_target_years=excluded.coverage_target_years,
                        history_policy=excluded.history_policy,
                        rate_limit_json=excluded.rate_limit_json,
                        metadata_json=excluded.metadata_json,
                        notes=excluded.notes,
                        updated_at=excluded.updated_at
                    """,
                    (
                        item.manifest_id,
                        item.source_profile,
                        item.source,
                        item.source_mode,
                        item.source_interface,
                        item.role,
                        item.priority,
                        1 if item.enabled else 0,
                        item.coverage_target_years,
                        item.history_policy,
                        _json_dumps(item.rate_limit),
                        _json_dumps(item.metadata),
                        item.notes,
                        now,
                        now,
                    ),
                )
        return len(manifests)

    def list_source_manifests(self, *, enabled_only: bool = True) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            where = "WHERE enabled = 1" if enabled_only else ""
            rows = conn.execute(
                f"""
                SELECT * FROM futures_source_manifests
                {where}
                ORDER BY priority, source_profile, source_mode
                """
            ).fetchall()
        return [self._source_manifest_payload(row) for row in rows]

    def list_categories(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            where = "WHERE active = 1" if active_only else ""
            rows = conn.execute(
                f"""
                SELECT * FROM futures_instrument_categories
                {where}
                ORDER BY parent_category, category
                """
            ).fetchall()
        return [self._category_payload(row) for row in rows]

    def get_instrument(self, instrument_id: str) -> Optional[Dict[str, Any]]:
        with self.get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM futures_instruments WHERE instrument_id = ?",
                (instrument_id,),
            ).fetchone()
        return self._instrument_payload(row) if row else None

    def list_contracts(
        self,
        *,
        instrument_id: Optional[str] = None,
        exchange: Optional[str] = None,
        contract_month: Optional[str] = None,
        active_only: bool = True,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if instrument_id:
            clauses.append("instrument_id = ?")
            params.append(instrument_id)
        if exchange:
            clauses.append("exchange = ?")
            params.append(str(exchange).upper())
        if contract_month:
            clauses.append("contract_month = ?")
            params.append(contract_month)
        if active_only:
            clauses.append("active = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM futures_contracts
                {where}
                ORDER BY instrument_id, contract_month, exchange_contract_code
                """,
                params,
            ).fetchall()
        return [self._contract_payload(row) for row in rows]

    def get_contract(self, contract_id: str) -> Optional[Dict[str, Any]]:
        with self.get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM futures_contracts WHERE contract_id = ?",
                (contract_id,),
            ).fetchone()
        return self._contract_payload(row) if row else None

    def get_contract_observed_windows(
        self,
        instrument_ids: Sequence[str],
    ) -> Dict[str, Dict[str, Any]]:
        normalized_ids = sorted({str(item or "").upper() for item in instrument_ids if str(item or "").strip()})
        if not normalized_ids:
            return {}
        placeholders = ",".join("?" for _ in normalized_ids)
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT
                    instrument_id,
                    MIN(COALESCE(listed_date, json_extract(metadata_json, '$.first_observed_trade_date'))) AS valid_from,
                    MAX(COALESCE(last_trade_date, json_extract(metadata_json, '$.last_observed_trade_date'))) AS valid_to,
                    COUNT(*) AS contract_count
                FROM futures_contracts
                WHERE instrument_id IN ({placeholders})
                GROUP BY instrument_id
                """,
                normalized_ids,
            ).fetchall()
        windows: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            valid_from = _date_key_or_none(row["valid_from"])
            valid_to = _date_key_or_none(row["valid_to"])
            if not valid_from and not valid_to:
                continue
            instrument_id = str(row["instrument_id"] or "").upper()
            windows[instrument_id] = {
                "status": "observed_contract_window",
                "valid_from": valid_from,
                "valid_to": valid_to,
                "source": "futures_contracts_observed_window",
                "reason": "contract_observed_trade_date_window",
                "contract_count": int(row["contract_count"] or 0),
            }
        return windows

    def list_continuous_mappings(
        self,
        series_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        clauses = ["series_id = ?"]
        params: List[Any] = [series_id]
        if start_date:
            clauses.append("trade_date >= ?")
            params.append(_date_key(start_date))
        if end_date:
            clauses.append("trade_date <= ?")
            params.append(_date_key(end_date))
        sql = f"""
            SELECT * FROM futures_continuous_mapping
            WHERE {' AND '.join(clauses)}
            ORDER BY trade_date ASC
        """
        if limit:
            sql += " LIMIT ?"
            params.append(int(limit))
        with self.get_connection() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._continuous_mapping_payload(row) for row in rows]

    def find_series(
        self,
        *,
        instrument_id: Optional[str] = None,
        series_type: Optional[str] = None,
        source_profile: Optional[str] = None,
        active_only: bool = True,
    ) -> List[Dict[str, Any]]:
        clauses: List[str] = []
        params: List[Any] = []
        if instrument_id:
            clauses.append("instrument_id = ?")
            params.append(instrument_id)
        if series_type:
            clauses.append("series_type = ?")
            params.append(series_type)
        if source_profile:
            clauses.append("source_profile = ?")
            params.append(source_profile)
        if active_only:
            clauses.append("active = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM futures_series
                {where}
                ORDER BY priority, source_profile, series_id
                """,
                params,
            ).fetchall()
        return [self._series_payload(row) for row in rows]

    def resolve_default_series(
        self,
        instrument_id: str,
        *,
        series_type: str = "main_continuous",
        source_profile: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        candidates = self.find_series(
            instrument_id=instrument_id,
            series_type=series_type,
            source_profile=source_profile,
            active_only=True,
        )
        if candidates:
            return candidates[0]
        fallback_id = make_futures_series_id(instrument_id, series_type)
        return self.get_series(fallback_id)

    def list_instruments(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            where = "WHERE active = 1" if active_only else ""
            rows = conn.execute(
                f"""
                SELECT * FROM futures_instruments
                {where}
                ORDER BY priority, exchange, symbol
                """
            ).fetchall()
        return [self._instrument_payload(row) for row in rows]

    def list_series(self, *, active_only: bool = True) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            where = "WHERE active = 1" if active_only else ""
            rows = conn.execute(
                f"""
                SELECT * FROM futures_series
                {where}
                ORDER BY priority, symbol, series_id
                """
            ).fetchall()
        return [self._series_payload(row) for row in rows]

    def get_series(self, series_id: str) -> Optional[Dict[str, Any]]:
        with self.get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM futures_series WHERE series_id = ?",
                (series_id,),
            ).fetchone()
        return self._series_payload(row) if row else None

    @staticmethod
    def _instrument_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["active"] = bool(payload.get("active"))
        payload["source_profiles"] = _json_loads(payload.pop("source_profiles_json", None), [])
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _category_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["active"] = bool(payload.get("active"))
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _contract_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["active"] = bool(payload.get("active"))
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _master_discovery_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["observed_contracts"] = _json_loads(payload.pop("observed_contracts_json", None), [])
        payload["evidence"] = _json_loads(payload.pop("evidence_json", None), {})
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        payload["active"] = bool(payload.get("active"))
        return payload

    @staticmethod
    def _continuous_mapping_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _series_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["active"] = bool(payload.get("active"))
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload

    @staticmethod
    def _source_manifest_payload(row: sqlite3.Row) -> Dict[str, Any]:
        payload = _row_to_dict(row)
        payload["enabled"] = bool(payload.get("enabled"))
        payload["rate_limit"] = _json_loads(payload.pop("rate_limit_json", None), {})
        payload["metadata"] = _json_loads(payload.pop("metadata_json", None), {})
        return payload
