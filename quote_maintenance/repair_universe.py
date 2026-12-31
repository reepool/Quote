"""Lifecycle-aware repair-universe governance extracted from ``DataManager``.

Encapsulates all local lifecycle filtering, index evidence normalization,
clipping, degraded-fallback recording, override validation, and operator-
requested current-master refresh orchestration without importing ``data_manager``.
"""

from __future__ import annotations

import logging
from collections import Counter
from datetime import date, timedelta
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from utils.config_manager import config_manager
from utils.date_utils import get_shanghai_time

from .models import DataGapInfo, coerce_date, date_text

from .repair_window import (
    format_repair_universe_summary as _format_repair_universe_summary,
    resolve_repair_window as _resolve_repair_window,
)
qm_logger = logging.getLogger("quote_maintenance.repair_universe")


class RepairUniverseGovernor:
    """Authoritative lifecycle filter and diagnostics owner for quote repair/backfill."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        data_config: Optional[Dict[str, Any]] = None,
        config_manager: Any = None,
        master_governance_runner: Optional[Callable[..., Any]] = None,
        master_governance_requirements_builder: Optional[Callable[..., Any]] = None,
        index_master_governance_config_getter: Optional[Callable[[], Dict[str, Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self.data_config: Dict[str, Any] = data_config if data_config is not None else {}
        self.config = config_manager
        self._master_governance_runner = master_governance_runner
        self._master_governance_requirements_builder = master_governance_requirements_builder
        self._index_master_governance_config_getter = index_master_governance_config_getter

    def _get_nested_config(self, key: str, default: Any = None) -> Any:
        if self.config is None:
            return default
        getter = getattr(self.config, "get_nested", None)
        if not callable(getter):
            return default
        return getter(key, default)

    def get_index_master_governance_config(self) -> Dict[str, Any]:
        """Return A-share index master-governance config with conservative defaults."""
        if self._index_master_governance_config_getter is not None:
            return self._index_master_governance_config_getter()
        default_master_admission = {
            "canonical_key": "instrument_id",
            "duplicate_key_policy": "skip_ambiguous",
            "ambiguous_duplicate_action": "skip",
            "collapse_identical_duplicates": True,
            "conflict_signature_fields": [
                "name",
                "market",
                "industry",
                "sector",
                "metadata.cni_code",
                "metadata.full_name",
            ],
        }
        defaults: Dict[str, Any] = {
            "enabled": False,
            "run_before_daily_update": True,
            "exchanges": ["SSE", "SZSE"],
            "official_sources": ["cnindex", "csindex"],
            "freshness_threshold_hours": 48,
            "stale_no_quote_trading_days": 10,
            "skip_stale_no_quote": True,
            "write_stale_no_quote": False,
            "allow_series_inference": True,
            "sample_limit": 10,
            "continue_on_failure": True,
            "timeout_sec": 120,
            "master_admission": default_master_admission,
        }
        raw_config = self.data_config.get("index_master_governance")
        if not isinstance(raw_config, dict):
            raw_config = self._get_nested_config("data_config.index_master_governance", {})
        if isinstance(raw_config, dict):
            raw_admission = raw_config.get("master_admission")
            defaults.update(raw_config)
            if isinstance(raw_admission, dict):
                defaults["master_admission"] = {**default_master_admission, **raw_admission}
        return defaults

    def get_repair_universe_governance_config(self) -> Dict[str, Any]:
        """Return local lifecycle-filter policy for historical repair/backfill."""
        index_config = self.get_index_master_governance_config()
        defaults: Dict[str, Any] = {
            "enabled": True,
            "default_mode": "historical_backfill",
            "sample_limit": 10,
            "allow_lifecycle_filter_override": True,
            "max_override_instruments": 50,
            "max_override_limit": 50,
            "current_repair_requires_tradable": True,
            "allow_inactive_pre_lifecycle_history": True,
            "skip_index_lifecycle_states": [
                "calculation_terminated",
                "inactive",
                "stale_no_quote",
            ],
            "enable_local_stale_no_quote": bool(index_config.get("skip_stale_no_quote", True)),
            "stale_no_quote_trading_days": int(
                index_config.get("stale_no_quote_trading_days", 10) or 10
            ),
            "stale_governance_continue_policy": "warn",
            "max_degraded_lifecycle_fallbacks_before_warning": 0,
        }
        raw_config = self.data_config.get("repair_universe_governance")
        if not isinstance(raw_config, dict):
            raw_config = self._get_nested_config("data_config.repair_universe_governance", {})
        if isinstance(raw_config, dict):
            defaults.update(raw_config)
        defaults["skip_index_lifecycle_states"] = {
            str(item).lower()
            for item in defaults.get("skip_index_lifecycle_states", [])
            if str(item).strip()
        }
        return defaults

    @staticmethod
    def normalize_repair_universe_mode(
        mode: Optional[str],
        *,
        dry_run: bool = False,
    ) -> str:
        """Normalize repair-universe execution mode names."""
        if dry_run:
            return "dry_run"
        normalized = str(mode or "historical_backfill").strip().lower()
        aliases = {
            "current": "current_repair",
            "repair": "current_repair",
            "historical": "historical_backfill",
            "backfill": "historical_backfill",
            "forensic": "override",
        }
        normalized = aliases.get(normalized, normalized)
        allowed = {"current_repair", "historical_backfill", "dry_run", "override"}
        if normalized not in allowed:
            raise ValueError(f"Unsupported repair universe mode: {mode}")
        return normalized

    @staticmethod
    def build_repair_universe_diagnostics(
        *,
        mode: str,
        start_date: Optional[date],
        end_date: Optional[date],
        override_lifecycle_filter: bool = False,
        enabled: bool = True,
    ) -> Dict[str, Any]:
        """Create the structured diagnostics payload used by repair jobs."""
        return {
            "enabled": enabled,
            "mode": mode,
            "start_date": start_date.isoformat() if start_date else None,
            "end_date": end_date.isoformat() if end_date else None,
            "override_lifecycle_filter": bool(override_lifecycle_filter),
            "input_instrument_count": 0,
            "eligible_instrument_count": 0,
            "clipped_instrument_count": 0,
            "skipped_instrument_count": 0,
            "skipped_gap_segment_count": 0,
            "skipped_missing_days": 0,
            "reason_distribution": {},
            "clip_reason_distribution": {},
            "degraded_fallback_count": 0,
            "degraded_fallback_samples": [],
            "samples": [],
            "clip_samples": [],
            "warnings": [],
            "errors": [],
            "current_master_refresh": {
                "requested": False,
                "status": "not_requested",
                "scopes": [],
                "operator_requested": False,
            },
        }

    def merge_repair_universe_diagnostics(
        self,
        target: Dict[str, Any],
        source: Dict[str, Any],
    ) -> None:
        """Merge one exchange's repair-universe diagnostics into an aggregate payload."""
        for key in (
            "input_instrument_count",
            "eligible_instrument_count",
            "clipped_instrument_count",
            "skipped_instrument_count",
            "skipped_gap_segment_count",
            "skipped_missing_days",
            "degraded_fallback_count",
        ):
            target[key] = int(target.get(key, 0) or 0) + int(source.get(key, 0) or 0)

        merged_counter = Counter(target.get("reason_distribution") or {})
        merged_counter.update(source.get("reason_distribution") or {})
        target["reason_distribution"] = dict(merged_counter)

        merged_clip = Counter(target.get("clip_reason_distribution") or {})
        merged_clip.update(source.get("clip_reason_distribution") or {})
        target["clip_reason_distribution"] = dict(merged_clip)

        sample_limit = int(self.get_repair_universe_governance_config().get("sample_limit", 10) or 0)
        if sample_limit > 0:
            rem_samples = max(0, sample_limit - len(target.get("samples") or []))
            target.setdefault("samples", []).extend((source.get("samples") or [])[:rem_samples])
            rem_clips = max(0, sample_limit - len(target.get("clip_samples") or []))
            target.setdefault("clip_samples", []).extend(
                (source.get("clip_samples") or [])[:rem_clips]
            )
        target.setdefault("warnings", []).extend(source.get("warnings") or [])
        target.setdefault("errors", []).extend(source.get("errors") or [])

    def record_repair_degraded_fallback(
        self,
        diagnostics: Dict[str, Any],
        instrument: Dict[str, Any],
        window: Dict[str, Any],
    ) -> None:
        """Record one bounded degraded lifecycle fallback sample."""
        sample_limit = int(
            self.get_repair_universe_governance_config().get("sample_limit", 10) or 0
        )
        samples = diagnostics.setdefault("degraded_fallback_samples", [])
        if sample_limit <= 0 or len(samples) >= sample_limit:
            return
        samples.append(
            {
                "instrument_id": instrument.get("instrument_id"),
                "symbol": instrument.get("symbol"),
                "exchange": instrument.get("exchange"),
                "type": instrument.get("type"),
                "status": instrument.get("status"),
                "reason": window.get("reason"),
                "start_date": date_text(window.get("start_date")),
                "end_date": date_text(window.get("end_date")),
                "degraded_fallback": True,
            }
        )

    def record_repair_universe_skip(
        self,
        diagnostics: Dict[str, Any],
        *,
        reason: str,
        instrument: Optional[Dict[str, Any]] = None,
        gap: Optional[DataGapInfo] = None,
        gap_segments: int = 0,
        missing_days: int = 0,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        detail: Optional[str] = None,
        evidence: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Append one bounded lifecycle-skip diagnostic."""
        reason = str(reason or "unknown")
        distribution = Counter(diagnostics.get("reason_distribution") or {})
        distribution[reason] += max(1, int(gap_segments or 1))
        diagnostics["reason_distribution"] = dict(distribution)
        if gap_segments:
            diagnostics["skipped_gap_segment_count"] += int(gap_segments)
        if missing_days:
            diagnostics["skipped_missing_days"] += int(missing_days)

        sample_limit = int(
            self.get_repair_universe_governance_config().get("sample_limit", 10) or 0
        )
        if sample_limit <= 0 or len(diagnostics.get("samples") or []) >= sample_limit:
            return

        source = instrument or {}
        sample: Dict[str, Any] = {
            "instrument_id": getattr(gap, "instrument_id", None) or source.get("instrument_id"),
            "symbol": getattr(gap, "symbol", None) or source.get("symbol"),
            "exchange": getattr(gap, "exchange", None) or source.get("exchange"),
            "type": source.get("type"),
            "status": source.get("status"),
            "reason": reason,
            "start_date": start_date.isoformat() if start_date else None,
            "end_date": end_date.isoformat() if end_date else None,
        }
        if gap is not None:
            sample.update(
                {
                    "gap_start": gap.gap_start.isoformat(),
                    "gap_end": gap.gap_end.isoformat(),
                    "gap_days": gap.gap_days,
                }
            )
        if detail:
            sample["detail"] = detail
        if evidence:
            sample.update(
                {
                    "evidence_source": evidence.get("source"),
                    "evidence_confidence": evidence.get("confidence"),
                    "boundary_date": evidence.get("boundary_date"),
                    "boundary_field": evidence.get("boundary_field"),
                }
            )
        diagnostics.setdefault("samples", []).append(sample)

    def record_repair_universe_clip(
        self,
        diagnostics: Dict[str, Any],
        *,
        reason: str,
        instrument: Dict[str, Any],
        start_date: Optional[date],
        end_date: Optional[date],
        evidence: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Record lifecycle clipping separately from lifecycle skips."""
        reason = str(reason or "unknown")
        distribution = Counter(diagnostics.get("clip_reason_distribution") or {})
        distribution[reason] += 1
        diagnostics["clip_reason_distribution"] = dict(distribution)

        sample_limit = int(
            self.get_repair_universe_governance_config().get("sample_limit", 10) or 0
        )
        if sample_limit <= 0 or len(diagnostics.get("clip_samples") or []) >= sample_limit:
            return

        sample: Dict[str, Any] = {
            "instrument_id": instrument.get("instrument_id"),
            "symbol": instrument.get("symbol"),
            "exchange": instrument.get("exchange"),
            "type": instrument.get("type"),
            "status": instrument.get("status"),
            "reason": reason,
            "start_date": start_date.isoformat() if start_date else None,
            "end_date": end_date.isoformat() if end_date else None,
        }
        if evidence:
            sample.update(
                {
                    "evidence_source": evidence.get("source"),
                    "evidence_confidence": evidence.get("confidence"),
                    "boundary_date": evidence.get("boundary_date"),
                    "boundary_field": evidence.get("boundary_field"),
                }
            )
        diagnostics.setdefault("clip_samples", []).append(sample)

    def validate_repair_universe_override(
        self,
        *,
        override_lifecycle_filter: bool,
        instrument_ids: Optional[List[str]] = None,
        limit: Optional[int] = None,
        config: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Reject broad lifecycle-filter overrides before quote source calls."""
        if not override_lifecycle_filter:
            return

        config = config or self.get_repair_universe_governance_config()
        if not config.get("allow_lifecycle_filter_override", True):
            raise ValueError("repair universe lifecycle-filter override is disabled by config")

        max_instruments = int(config.get("max_override_instruments", 50) or 50)
        max_limit = int(config.get("max_override_limit", max_instruments) or max_instruments)
        bounded_ids = [item for item in (instrument_ids or []) if str(item).strip()]
        if bounded_ids:
            if len(set(bounded_ids)) > max_instruments:
                raise ValueError(
                    f"repair universe override target set is too broad: "
                    f"{len(set(bounded_ids))}>{max_instruments}"
                )
            return

        if limit is not None and 0 < int(limit) <= max_limit:
            return

        raise ValueError(
            "repair universe lifecycle-filter override requires explicit "
            "instrument_ids or a small repair_universe_limit"
        )

    @staticmethod
    def instrument_types_for_governance_scopes(
        scopes: Optional[List[str]],
        fallback: List[str],
    ) -> List[str]:
        """Map explicit governance scopes to instrument types for refresh calls."""
        if not scopes:
            return fallback
        mapped: Set[str] = set()
        for scope in scopes:
            normalized = str(scope or "").strip().lower()
            if normalized == "a_share_index":
                mapped.add("index")
            elif normalized in {"a_share_stock", "hkex_instrument"}:
                mapped.add("stock")
        return sorted(mapped) or fallback

    async def run_repair_current_master_refresh(
        self,
        *,
        job_name: str,
        exchanges: List[str],
        instrument_types: List[str],
        target_date: date,
        scopes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Run operator-requested current master refresh for repair workflows."""
        started_at = get_shanghai_time()
        if (
            self._master_governance_requirements_builder is None
            or self._master_governance_runner is None
        ):
            return {
                "status": "skipped",
                "action": "skipped",
                "reason": "master_governance_runner_not_configured",
                "job_name": job_name,
                "job_type": "historical",
                "started_at": started_at.isoformat(),
                "finished_at": get_shanghai_time().isoformat(),
                "elapsed_sec": 0.0,
                "summary": {"exchanges": [], "active_count": 0},
                "exchanges": {},
                "children": [],
                "warnings": [],
                "errors": [],
            }

        requirements = self._master_governance_requirements_builder(
            job_name=job_name,
            exchanges=exchanges,
            instrument_types=instrument_types,
            job_type="historical",
            target_date=target_date,
            force_refresh=True,
        )
        requested_scopes = {
            str(scope).strip() for scope in (scopes or []) if str(scope).strip()
        }
        if requested_scopes:
            requirements = [
                requirement
                for requirement in requirements
                if requirement.scope in requested_scopes
            ]
        if not requirements:
            return {
                "status": "skipped",
                "action": "skipped",
                "reason": "no_requested_master_governance_scope",
                "job_name": job_name,
                "job_type": "historical",
                "started_at": started_at.isoformat(),
                "finished_at": get_shanghai_time().isoformat(),
                "elapsed_sec": 0.0,
                "summary": {"exchanges": [], "active_count": 0},
                "exchanges": {},
                "children": [],
                "warnings": [],
                "errors": [],
            }
        result = await self._master_governance_runner(requirements)
        result["job_name"] = job_name
        result["job_type"] = "historical"
        result["operator_requested_for_historical_repair"] = True
        return result

    async def load_index_lifecycle_evidence_by_instrument(
        self,
        exchanges: List[str],
        states: List[str],
    ) -> Dict[str, Dict[str, Any]]:
        """Read local index lifecycle evidence and select terminal-boundary rows by authority."""
        if not hasattr(self.db_ops, "get_index_lifecycle_evidence"):
            return {}
        try:
            rows = await self.db_ops.get_index_lifecycle_evidence(
                exchanges=exchanges,
                states=states,
            )
        except Exception as exc:
            qm_logger.warning("[RepairUniverse] Failed to load index lifecycle evidence: %s", exc)
            return {}

        evidence_by_id: Dict[str, Dict[str, Any]] = {}
        for row in rows or []:
            instrument_id = row.get("instrument_id")
            if not instrument_id:
                continue
            normalized = self.normalize_index_lifecycle_evidence(row)
            existing = evidence_by_id.get(instrument_id)
            if existing is None or int(normalized.get("_evidence_precedence", 0) or 0) > int(
                existing.get("_evidence_precedence", 0) or 0
            ):
                evidence_by_id[instrument_id] = normalized
        return evidence_by_id

    def normalize_index_lifecycle_evidence(self, row: Dict[str, Any]) -> Dict[str, Any]:
        """Attach repair-specific authority metadata to one index lifecycle evidence row."""
        evidence = dict(row or {})
        state = str(evidence.get("lifecycle_state") or "").strip().lower()
        source = str(evidence.get("source") or "").strip().lower()
        confidence = str(evidence.get("confidence") or "").strip().lower()
        event_type = str(evidence.get("event_type") or "").strip().lower()
        last_quote_date = coerce_date(evidence.get("last_quote_date"))
        effective_date = coerce_date(evidence.get("effective_date"))

        degraded = (
            state == "stale_no_quote"
            or source == "local_quote_freshness"
            or confidence in {"quote_gap", "local_quote_gap", "local_stale_no_quote"}
        )
        official = (
            source.startswith("cnindex")
            or source.startswith("csindex")
            or confidence
            in {"direct", "official", "series_inferred", "official_master_metadata_only"}
        )
        inferred = (
            "inferred" in confidence
            or "local_quote_boundary" in confidence
            or "inferred" in event_type
            or "inference" in source
        )

        if last_quote_date:
            boundary_date = last_quote_date
            boundary_field = "last_quote_date"
        elif effective_date:
            boundary_date = effective_date
            boundary_field = "effective_date"
        else:
            boundary_date = None
            boundary_field = None

        precedence = 0
        if boundary_field == "last_quote_date" and official and not degraded and not inferred:
            precedence = 500
        elif boundary_field == "last_quote_date" and official and inferred:
            precedence = 450
        elif boundary_field == "last_quote_date" and not degraded:
            precedence = 350
        elif boundary_field == "effective_date" and official and not degraded:
            precedence = 300
        elif state in {"metadata_only", "inactive", "calculation_terminated"}:
            precedence = 250
        elif boundary_field == "last_quote_date" and degraded:
            precedence = 100
        elif degraded:
            precedence = 50

        if degraded:
            boundary_reason = "index_lifecycle_stale_no_quote_fallback"
        elif boundary_field == "last_quote_date":
            boundary_reason = "index_lifecycle_last_quote_date"
        elif boundary_field == "effective_date":
            boundary_reason = "index_lifecycle_effective_date"
        else:
            boundary_reason = f"index_lifecycle_{state}" if state else "index_lifecycle_unknown"

        evidence["_terminal_boundary"] = boundary_date
        evidence["_terminal_boundary_field"] = boundary_field
        evidence["_terminal_boundary_reason"] = boundary_reason
        evidence["_terminal_boundary_degraded"] = degraded
        evidence["_evidence_precedence"] = precedence
        return evidence

    async def load_first_quote_dates_by_instrument(
        self,
        instrument_ids: List[str],
    ) -> Dict[str, date]:
        """Return first local quote dates for a bounded instrument set."""
        unique_ids = [item for item in dict.fromkeys(instrument_ids or []) if item]
        if not unique_ids or not hasattr(self.db_ops, "execute_read_query"):
            return {}

        first_dates: Dict[str, date] = {}
        chunk_size = 500
        for offset in range(0, len(unique_ids), chunk_size):
            chunk = unique_ids[offset : offset + chunk_size]
            placeholders = ", ".join(f":id_{idx}" for idx in range(len(chunk)))
            params = {f"id_{idx}": instrument_id for idx, instrument_id in enumerate(chunk)}
            try:
                rows = await self.db_ops.execute_read_query(
                    f"""
                    SELECT instrument_id, MIN(date(time)) AS first_quote_date
                    FROM daily_quotes
                    WHERE instrument_id IN ({placeholders})
                    GROUP BY instrument_id
                    """,
                    params,
                )
            except Exception as exc:
                qm_logger.warning("[RepairUniverse] Failed to load first quote dates: %s", exc)
                continue
            for row in rows or []:
                parsed = coerce_date(row.get("first_quote_date"))
                instrument_id = row.get("instrument_id")
                if instrument_id and parsed:
                    first_dates[instrument_id] = parsed
        return first_dates

    def resolve_repair_window_for_instrument(
        self,
        instrument: Dict[str, Any],
        *,
        start_date: Optional[date],
        end_date: date,
        mode: str,
        config: Dict[str, Any],
        lifecycle_evidence: Optional[Dict[str, Any]] = None,
        latest_quote_date: Optional[date] = None,
        first_quote_date: Optional[date] = None,
        override_lifecycle_filter: bool = False,
    ) -> Dict[str, Any]:
        """Return lifecycle-aware repair window for one local instrument row."""
        return _resolve_repair_window(
            instrument,
            start_date=start_date,
            end_date=end_date,
            mode=mode,
            config=config,
            lifecycle_evidence=lifecycle_evidence,
            latest_quote_date=latest_quote_date,
            first_quote_date=first_quote_date,
            override_lifecycle_filter=override_lifecycle_filter,
        )

    async def filter_repair_universe(
        self,
        instruments: List[Dict[str, Any]],
        *,
        start_date: Optional[date],
        end_date: date,
        mode: Optional[str] = None,
        instrument_ids: Optional[List[str]] = None,
        override_lifecycle_filter: bool = False,
        limit: Optional[int] = None,
        dry_run: bool = False,
    ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Filter and clip local repair/backfill instruments by lifecycle state."""
        config = self.get_repair_universe_governance_config()
        normalized_mode = self.normalize_repair_universe_mode(
            mode or config.get("default_mode"),
            dry_run=dry_run,
        )
        override_lifecycle_filter = bool(override_lifecycle_filter) or normalized_mode == "override"
        self.validate_repair_universe_override(
            override_lifecycle_filter=override_lifecycle_filter,
            instrument_ids=instrument_ids,
            limit=limit,
            config=config,
        )

        diagnostics = self.build_repair_universe_diagnostics(
            mode=normalized_mode,
            start_date=start_date,
            end_date=end_date,
            override_lifecycle_filter=override_lifecycle_filter,
            enabled=bool(config.get("enabled", True)),
        )
        diagnostics["input_instrument_count"] = len(instruments or [])

        if not config.get("enabled", True):
            eligible = [dict(item) for item in (instruments or [])]
            diagnostics["eligible_instrument_count"] = len(eligible)
            return eligible, diagnostics

        if instrument_ids:
            requested_ids = {str(item).strip() for item in instrument_ids if str(item).strip()}
            instruments = [
                item
                for item in (instruments or [])
                if item.get("instrument_id") in requested_ids
            ]

        if limit is not None and int(limit) > 0:
            instruments = list(instruments or [])[: int(limit)]

        states = list(config.get("skip_index_lifecycle_states") or [])
        exchanges = sorted(
            {str(item.get("exchange")).upper() for item in (instruments or []) if item.get("exchange")}
        )
        evidence_by_id = await self.load_index_lifecycle_evidence_by_instrument(exchanges, states)
        first_quote_dates_by_id = await self.load_first_quote_dates_by_instrument(
            [
                item.get("instrument_id")
                for item in instruments or []
                if str(item.get("exchange") or "").upper() == "HKEX"
                and str(item.get("type") or "").lower() == "stock"
                and str(item.get("status") or "").lower() == "active"
                and item.get("trading_status") in (None, 1, True, "1")
                and not coerce_date(item.get("listed_date"))
                and item.get("instrument_id")
            ]
        )

        eligible: List[Dict[str, Any]] = []
        index_stale_checked = 0
        for instrument in instruments or []:
            latest_quote_date = None
            instrument_type = str(instrument.get("type") or "").lower()
            exchange = str(instrument.get("exchange") or "").upper()
            needs_latest = (
                (
                    instrument_type == "index"
                    and exchange in {"SSE", "SZSE"}
                    and config.get("enable_local_stale_no_quote", True)
                )
                or (
                    instrument_type == "stock"
                    and exchange in set(config_manager.get_exchange_rules().a_share_exchanges)
                    and instrument.get("is_active") in (False, 0, "0")
                    and not coerce_date(instrument.get("delisted_date"))
                    and str(instrument.get("status") or "").lower() not in {"active", "active_quote"}
                    and config.get("enable_a_share_stock_last_quote_fallback", True)
                )
                or (
                    instrument_type == "stock"
                    and exchange == "HKEX"
                    and str(instrument.get("status") or "").lower() == "suspended"
                    and instrument.get("trading_status") in (0, "0", False)
                )
            )
            if needs_latest:
                try:
                    latest_quote_date = coerce_date(
                        await self.db_ops.get_latest_quote_date(instrument.get("instrument_id"))
                    )
                    if instrument_type == "index":
                        index_stale_checked += 1
                except Exception as exc:
                    diagnostics["warnings"].append(
                        f"latest quote lookup failed for {instrument.get('instrument_id')}: {exc}"
                    )

            window = self.resolve_repair_window_for_instrument(
                instrument,
                start_date=start_date,
                end_date=end_date,
                mode=normalized_mode,
                config=config,
                lifecycle_evidence=evidence_by_id.get(instrument.get("instrument_id")),
                latest_quote_date=latest_quote_date,
                first_quote_date=first_quote_dates_by_id.get(instrument.get("instrument_id")),
                override_lifecycle_filter=override_lifecycle_filter,
            )
            if not window.get("eligible"):
                diagnostics["skipped_instrument_count"] += 1
                self.record_repair_universe_skip(
                    diagnostics,
                    reason=window.get("reason", "outside_lifecycle_window"),
                    instrument=instrument,
                    start_date=window.get("start_date"),
                    end_date=window.get("end_date"),
                    evidence=window.get("evidence"),
                )
                if window.get("degraded_fallback"):
                    diagnostics["degraded_fallback_count"] += 1
                    self.record_repair_degraded_fallback(diagnostics, instrument, window)
                continue

            item = dict(instrument)
            item["_repair_start_date"] = window.get("start_date")
            item["_repair_end_date"] = window.get("end_date")
            item["_repair_universe_reason"] = window.get("reason")
            item["_repair_universe_clipped"] = bool(window.get("clipped"))
            if window.get("clipped"):
                diagnostics["clipped_instrument_count"] += 1
                self.record_repair_universe_clip(
                    diagnostics,
                    reason=window.get("reason", "outside_lifecycle_window"),
                    instrument=instrument,
                    start_date=window.get("start_date"),
                    end_date=window.get("end_date"),
                    evidence=window.get("evidence"),
                )
            if window.get("degraded_fallback"):
                diagnostics["degraded_fallback_count"] += 1
                self.record_repair_degraded_fallback(diagnostics, instrument, window)
            eligible.append(item)

        if index_stale_checked == 0 and any(
            str(item.get("type") or "").lower() == "index" for item in instruments or []
        ):
            diagnostics["warnings"].append(
                "index lifecycle stale-no-quote diagnostics were not evaluated for this universe"
            )

        fallback_warning_threshold = int(
            config.get("max_degraded_lifecycle_fallbacks_before_warning", 0) or 0
        )
        if int(diagnostics.get("degraded_fallback_count", 0) or 0) > fallback_warning_threshold:
            diagnostics["warnings"].append(
                "degraded index lifecycle fallback used "
                f"{diagnostics.get('degraded_fallback_count', 0)} times"
            )

        diagnostics["eligible_instrument_count"] = len(eligible)
        return eligible, diagnostics

    async def is_gap_lifecycle_eligible(
        self,
        gap: DataGapInfo,
        instrument: Dict[str, Any],
        *,
        mode: str = "historical_backfill",
        override_lifecycle_filter: bool = False,
    ) -> Tuple[bool, Optional[date], Optional[date], str]:
        """Re-check one persisted gap before source routing."""
        config = self.get_repair_universe_governance_config()
        evidence_by_id = await self.load_index_lifecycle_evidence_by_instrument(
            [gap.exchange],
            list(config.get("skip_index_lifecycle_states") or []),
        )
        latest_quote_date = None
        first_quote_date = None
        if (
            str(instrument.get("type") or "").lower() == "index"
            and str(instrument.get("exchange") or gap.exchange).upper() in {"SSE", "SZSE"}
            and config.get("enable_local_stale_no_quote", True)
        ):
            try:
                latest_quote_date = coerce_date(
                    await self.db_ops.get_latest_quote_date(instrument.get("instrument_id"))
                )
            except Exception:
                latest_quote_date = None
        if (
            str(instrument.get("type") or "").lower() == "stock"
            and str(instrument.get("exchange") or gap.exchange).upper() == "HKEX"
            and str(instrument.get("status") or "").lower() == "active"
            and instrument.get("trading_status") in (None, 1, True, "1")
            and not coerce_date(instrument.get("listed_date"))
        ):
            first_quote_date = (
                await self.load_first_quote_dates_by_instrument([instrument.get("instrument_id")])
            ).get(instrument.get("instrument_id"))

        window = self.resolve_repair_window_for_instrument(
            instrument,
            start_date=gap.gap_start,
            end_date=gap.gap_end,
            mode=self.normalize_repair_universe_mode(mode),
            config=config,
            lifecycle_evidence=evidence_by_id.get(instrument.get("instrument_id")),
            latest_quote_date=latest_quote_date,
            first_quote_date=first_quote_date,
            override_lifecycle_filter=override_lifecycle_filter,
        )
        return (
            bool(window.get("eligible")),
            window.get("start_date"),
            window.get("end_date"),
            str(window.get("reason") or "outside_lifecycle_window"),
        )

    @staticmethod
    def format_repair_universe_summary(diagnostics: Optional[Dict[str, Any]]) -> str:
        """Return a compact report summary for repair-universe lifecycle filtering."""
        return _format_repair_universe_summary(diagnostics)


__all__ = ["RepairUniverseGovernor"]
