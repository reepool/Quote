"""Read-only adjustment-factor and corporate-action query service.

Migrates the factor cache, runtime activation merge, cached factor bundle
resolution, cache invalidation, and pending TDX XDXR summary out of
``data_manager.py`` while reserving bounded ``max_entries`` / ``ttl_seconds``
cache hooks for Stage 4B (ARCH-21).
"""

from __future__ import annotations

import inspect
import logging
import time
from datetime import date
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from corporate_actions.models import (
    AdjustmentFactorBundle,
    CorporateActionStage,
    FactorCachePolicy,
    FactorGovernanceSnapshot,
)
from corporate_actions.policies import (
    DEFAULT_CANONICAL_SERIES_VERSION,
    LEGACY_CANONICAL_SERIES_VERSION,
    date_text,
    resolve_factor_read_dataset_policy,
)
from corporate_actions.state_machine import CorporateActionStateMachine
from utils.bounded_cache import BoundedTTLCache

logger = logging.getLogger("quote_system.corporate_actions.read_service")
DEFAULT_FACTOR_CACHE_MAX_ENTRIES = 1024


class FactorActivationUnavailableError(RuntimeError):
    """Raised when no explicit series version is given and activation is invalid."""


def _resolve_narrow_repo(db_ops: Any, attr_name: str, explicit: Any = None) -> Any:
    """Resolve an optional narrow Quote repository, avoiding Mock auto-children."""
    if explicit is not None:
        return explicit
    if db_ops is None:
        return None
    if attr_name in getattr(db_ops, "__dict__", ()) or isinstance(
        getattr(type(db_ops), attr_name, None), property
    ):
        candidate = getattr(db_ops, attr_name, None)
        if candidate is not None:
            return candidate
    return db_ops


class CorporateActionReadService:
    """Single read-only facade for adjustment factors and corporate-action queries."""

    def __init__(
        self,
        db_ops: Any = None,
        *,
        corporate_action_repo: Any = None,
        daily_quote_repo: Any = None,
        data_config: Optional[Mapping[str, Any]] = None,
        factor_cache: Optional[Dict[str, Tuple[float, Dict[str, Any]]]] = None,
        ttl_seconds: float = 3600.0,
        max_entries: Optional[int] = None,
        activation_loader: Optional[
            Callable[[], Tuple[Dict[str, Any], Dict[str, Any]]]
        ] = None,
        state_machine: Optional[CorporateActionStateMachine] = None,
        cache_invalidator: Optional[Callable[[Optional[str]], None]] = None,
        on_activation_state_changed: Optional[
            Callable[[Any, Any, Any], None]
        ] = None,
    ) -> None:
        self.db_ops = db_ops
        self._explicit_corporate_action_repo = corporate_action_repo
        self._explicit_daily_quote_repo = daily_quote_repo
        self.corporate_action_repo = _resolve_narrow_repo(
            db_ops, "corporate_action_repo", corporate_action_repo
        )
        self.daily_quote_repo = _resolve_narrow_repo(
            db_ops, "daily_quote_repo", daily_quote_repo
        )
        self.data_config: Mapping[str, Any] = (
            data_config if data_config is not None else {}
        )
        policy = FactorCachePolicy(ttl_seconds=ttl_seconds, max_entries=max_entries)
        self.cache_policy = policy
        self._FACTOR_CACHE_TTL: float = policy.ttl_seconds
        effective_max_entries = (
            policy.max_entries
            if policy.max_entries is not None
            else DEFAULT_FACTOR_CACHE_MAX_ENTRIES
        )
        self._max_entries: Optional[int] = (
            policy.max_entries if factor_cache is not None else effective_max_entries
        )
        # Allow sharing the caller's dict reference so legacy DataManager
        # unit tests reading/mutating ``dm._factor_cache`` stay consistent.
        self._factor_cache: Any = (
            factor_cache
            if factor_cache is not None
            else BoundedTTLCache(
                max_entries=effective_max_entries,
                ttl_seconds=policy.ttl_seconds,
            )
        )
        self._factor_activation_signature: Any = None
        self._factor_activation: Any = None
        self._factor_activation_error: Optional[str] = None
        self._activation_loader = activation_loader
        self._state_machine = state_machine
        self._cache_invalidator = cache_invalidator
        self._on_activation_state_changed = on_activation_state_changed

    @property
    def factor_cache(self) -> Dict[str, Tuple[float, Dict[str, Any]]]:
        """Expose the underlying factor cache mapping."""
        return self._factor_cache

    @property
    def factor_cache_ttl(self) -> float:
        """Return configured cache TTL in seconds."""
        return self._FACTOR_CACHE_TTL

    @property
    def max_entries(self) -> Optional[int]:
        """Return configured bounded cache capacity (None = unbounded)."""
        return self._max_entries

    def _store_cache_entry(
        self,
        cache_key: str,
        timestamp: float,
        bundle: Dict[str, Any],
    ) -> None:
        """Insert a cache entry and enforce optional bounded capacity."""
        if self._max_entries == 0:
            return
        if isinstance(self._factor_cache, BoundedTTLCache):
            self._factor_cache.set(
                cache_key,
                (timestamp, bundle),
                ttl_seconds=self._FACTOR_CACHE_TTL,
            )
            return
        if cache_key in self._factor_cache:
            self._factor_cache.pop(cache_key, None)
        self._factor_cache[cache_key] = (timestamp, bundle)
        if self._max_entries is not None:
            while len(self._factor_cache) > self._max_entries:
                oldest_key = next(iter(self._factor_cache))
                self._factor_cache.pop(oldest_key, None)

    def effective_adjustment_factor_governance(
        self,
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Merge configured defaults with the validated runtime activation."""
        if self._activation_loader is not None:
            return self._activation_loader()

        from data_sources.a_share_factor_activation import (
            FactorActivationError,
            load_factor_activation,
            resolve_factor_activation_path,
        )

        governance = dict(
            self.data_config.get("adjustment_factor_governance") or {}
        )
        path = resolve_factor_activation_path(
            self.data_config.get("data_dir", "data")
        )
        try:
            stat = path.stat()
            signature = (True, stat.st_mtime_ns, stat.st_size)
        except FileNotFoundError:
            signature = (False, None, None)
        if signature != self._factor_activation_signature:
            try:
                self._factor_activation = load_factor_activation(path)
                self._factor_activation_error = None
            except FactorActivationError as exc:
                self._factor_activation = None
                self._factor_activation_error = str(exc)
                logger.error(
                    "[CorporateActionReadService] Invalid factor activation "
                    "manifest; canonical reads will remain unavailable until "
                    "repaired: %s",
                    exc,
                )
            self._factor_activation_signature = signature
            if self._on_activation_state_changed is not None:
                self._on_activation_state_changed(
                    self._factor_activation_signature,
                    self._factor_activation,
                    self._factor_activation_error,
                )
            self.invalidate_factor_cache()

        metadata: Dict[str, Any] = {
            "path": str(path),
            "source": (
                "runtime_manifest"
                if self._factor_activation is not None
                else "configured_default"
            ),
            "error": self._factor_activation_error,
        }
        if self._factor_activation is not None:
            governance["read_dataset"] = self._factor_activation.read_dataset
            if self._factor_activation.canonical_series_version:
                governance["canonical_series_version"] = (
                    self._factor_activation.canonical_series_version
                )
            metadata.update(self._factor_activation.as_dict())
        return governance, metadata

    def _effective_adjustment_factor_governance(
        self,
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Compatibility alias matching legacy DataManager naming."""
        return self.effective_adjustment_factor_governance()

    def get_governance_snapshot(self) -> FactorGovernanceSnapshot:
        """Return typed governance snapshot for the current runtime config."""
        governance, activation = self.effective_adjustment_factor_governance()
        return FactorGovernanceSnapshot(
            read_dataset=str(governance.get("read_dataset", "legacy")).lower(),
            canonical_series_version=str(
                governance.get(
                    "canonical_series_version",
                    LEGACY_CANONICAL_SERIES_VERSION,
                )
            ).strip(),
            allow_legacy_fallback=bool(
                governance.get("allow_legacy_fallback", False)
            ),
            activation=activation,
            raw_governance=governance,
        )

    def resolve_adjustment_factor_series_version(
        self,
        requested: Optional[str],
        *,
        default_version: str = DEFAULT_CANONICAL_SERIES_VERSION,
    ) -> str:
        """Resolve active canonical series version; fail closed on bad activation."""
        explicit = str(requested).strip() if requested is not None else ""
        if explicit:
            return explicit
        governance, activation = self.effective_adjustment_factor_governance()
        if activation.get("error"):
            raise FactorActivationUnavailableError(
                "canonical factor activation is invalid: "
                + str(activation["error"])
            )
        return str(
            governance.get("canonical_series_version") or default_version
        )

    async def get_cached_adjustment_factors(
        self, instrument_id: str
    ) -> List[Dict[str, Any]]:
        """Get adjustment factors with in-memory TTL cache."""
        bundle = await self.get_cached_adjustment_factor_bundle(instrument_id)
        return bundle["factors"]

    async def get_cached_adjustment_factor_bundle(
        self, instrument_id: str
    ) -> Dict[str, Any]:
        """Return factors plus configured dataset/version provenance."""
        governance, activation_metadata = (
            self.effective_adjustment_factor_governance()
        )
        requested_dataset = str(governance.get("read_dataset", "legacy")).lower()
        series_version = str(
            governance.get(
                "canonical_series_version",
                LEGACY_CANONICAL_SERIES_VERSION,
            )
        ).strip()
        if not series_version or len(series_version) > 64:
            raise ValueError(
                "canonical_series_version must contain 1 to 64 characters"
            )
        allow_legacy_fallback = bool(
            governance.get("allow_legacy_fallback", False)
        )
        cache_key = (
            f"{requested_dataset}:{series_version}:{int(allow_legacy_fallback)}:"
            f"{instrument_id}"
        )
        now = time.monotonic()
        cached = self._factor_cache.get(cache_key)
        if cached is not None:
            ts, bundle = cached
            if (now - ts) < self._FACTOR_CACHE_TTL:
                return bundle

        actual_dataset = requested_dataset
        fallback_used = False
        availability_error = None
        factors: List[Dict[str, Any]] = []
        series_status = None
        instrument_status = None
        activation_error = str(activation_metadata.get("error") or "").strip()

        routing = resolve_factor_read_dataset_policy(
            requested_dataset,
            instrument_id=instrument_id,
            activation_error=activation_error,
        )
        route = routing["route"]

        ca_repo = _resolve_narrow_repo(
            self.db_ops, "corporate_action_repo", self._explicit_corporate_action_repo
        )
        if route == "activation_error":
            availability_error = routing["availability_error"]
        elif route == "non_a_share_composite":
            # The promoted CNInfo series covers SSE/SZSE A shares only. Other
            # markets keep their independently maintained composite factors.
            factors = await ca_repo.get_adjustment_factors(instrument_id)
            actual_dataset = "baostock_sina_composite"
        elif route == "a_share_canonical":
            status_loader = getattr(
                ca_repo,
                "get_adjustment_factor_series_status_light",
                None,
            )
            if callable(status_loader) and inspect.iscoroutinefunction(
                status_loader
            ):
                series_status = await status_loader(series_version)
            else:
                series_status = (
                    await ca_repo.get_adjustment_factor_series_status(
                        series_version
                    )
                )
            if (
                not availability_error
                and series_status
                and series_status.get("promotion_eligible")
            ):
                instrument_status = (
                    await ca_repo.get_adjustment_factor_instrument_status(
                        instrument_id, series_version
                    )
                )
                coverage_status = (
                    instrument_status.get("coverage_status")
                    if instrument_status
                    else None
                )
                if coverage_status == "complete_with_events":
                    factors = await ca_repo.get_canonical_adjustment_factors(
                        instrument_id, series_version
                    )
                    if not factors:
                        availability_error = (
                            "canonical coverage says events exist but no "
                            "factor rows were found"
                        )
                    else:
                        decision_loader = getattr(
                            ca_repo,
                            "get_adjustment_factor_decisions",
                            None,
                        )
                        decisions = (
                            await decision_loader(
                                series_version=series_version,
                                instrument_id=instrument_id,
                            )
                            if callable(decision_loader)
                            and inspect.iscoroutinefunction(decision_loader)
                            else [
                                item
                                for item in (
                                    (series_status or {}).get("decisions")
                                    or []
                                )
                                if item.get("instrument_id") == instrument_id
                            ]
                        )
                        if not decisions:
                            availability_error = (
                                "canonical selection decisions are missing for "
                                f"{instrument_id}; run the canonical decision "
                                "migration before serving adjusted quotes"
                            )
                            factors = []
                        continuity_segments = [
                            {
                                "segment_id": item.get("segment_id"),
                                "start_date": item.get("start_date"),
                                "end_date": item.get("end_date"),
                                "reset_at_start": bool(
                                    item.get("reset_at_start")
                                ),
                            }
                            for item in decisions
                            if str(item.get("instrument_id") or "").strip()
                            == instrument_id
                        ]
                        if continuity_segments and not availability_error:
                            factors = [
                                {
                                    **factor,
                                    "continuity_segments": continuity_segments,
                                }
                                for factor in factors
                            ]
                elif coverage_status == "complete_no_events":
                    factors = []
                else:
                    availability_error = (
                        "canonical factor coverage is unavailable for "
                        f"{instrument_id}"
                    )
            elif not availability_error:
                availability_error = (
                    f"canonical factor series {series_version} is not "
                    "promotion eligible"
                )
            if (
                availability_error
                and allow_legacy_fallback
                and not activation_error
            ):
                factors = await ca_repo.get_adjustment_factors(instrument_id)
                actual_dataset = "legacy"
                fallback_used = True
                availability_error = None
        else:
            factors = await ca_repo.get_adjustment_factors(instrument_id)
            actual_dataset = requested_dataset

        bundle = AdjustmentFactorBundle(
            factors=tuple(factors),
            requested_dataset=requested_dataset,
            actual_dataset=actual_dataset,
            series_version=(
                series_version if actual_dataset == "canonical" else None
            ),
            fallback_used=fallback_used,
            availability_error=availability_error,
            series_status=series_status,
            instrument_status=instrument_status,
            activation=activation_metadata,
        ).to_dict()

        if self._state_machine is not None:
            self._state_machine.record_transition(
                CorporateActionStage.FACTOR_READ,
                CorporateActionStage.FACTOR_READ,
                candidate_key=instrument_id,
                reason=f"bundle_read:{actual_dataset}",
                metadata={"fallback_used": fallback_used},
            )

        self._store_cache_entry(cache_key, now, bundle)
        return bundle

    def invalidate_factor_cache(
        self, instrument_id: Optional[str] = None
    ) -> None:
        """Clear cached adjustment factors for one instrument or all."""
        if instrument_id:
            suffix = f":{instrument_id}"
            for key in [key for key in self._factor_cache if key.endswith(suffix)]:
                self._factor_cache.pop(key, None)
        else:
            self._factor_cache.clear()
        if self._cache_invalidator is not None:
            self._cache_invalidator(instrument_id)
        logger.debug(
            "[CorporateActionReadService] Factor cache cleared for %s",
            instrument_id or "ALL",
        )

    async def get_tdx_xdxr_pending_factor_summary(
        self,
        *,
        start_date: date,
        end_date: date,
        instrument_ids: List[str],
        sample_limit: int = 20,
    ) -> Dict[str, Any]:
        """Summarize persisted XDXR events that still lack prior-close evidence."""
        normalized_ids = list(
            dict.fromkeys(
                str(item).strip()
                for item in (instrument_ids or [])
                if str(item).strip()
            )
        )
        rows: List[Dict[str, Any]] = []
        for offset in range(0, len(normalized_ids), 500):
            chunk = normalized_ids[offset : offset + 500]
            placeholders = ", ".join(f":id_{idx}" for idx in range(len(chunk)))
            params: Dict[str, Any] = {
                f"id_{idx}": instrument_id
                for idx, instrument_id in enumerate(chunk)
            }
            params.update(
                {
                    "start_date": start_date.isoformat(),
                    "end_date": end_date.isoformat(),
                }
            )
            quote_repo = _resolve_narrow_repo(
                self.db_ops, "daily_quote_repo", self._explicit_daily_quote_repo
            )
            rows.extend(
                await quote_repo.execute_read_query(
                    f"""
                    SELECT instrument_id, date(ex_date) AS ex_date,
                           fenhong, songzhuangu, peigu, peigujia
                    FROM adjustment_factors_tdx
                    WHERE instrument_id IN ({placeholders})
                      AND date(ex_date) BETWEEN :start_date AND :end_date
                      AND validation_result = 'pending_factor_missing_pre_close'
                    ORDER BY instrument_id, ex_date
                    """,
                    params,
                )
            )

        pending_ids = sorted(
            {
                row.get("instrument_id")
                for row in rows
                if row.get("instrument_id")
            }
        )
        cash_events = sum(float(row.get("fenhong") or 0.0) > 0 for row in rows)
        samples = [
            {
                "instrument_id": row.get("instrument_id"),
                "ex_date": date_text(row.get("ex_date")),
                "fenhong": float(row.get("fenhong") or 0.0),
                "songzhuangu": float(row.get("songzhuangu") or 0.0),
                "peigu": float(row.get("peigu") or 0.0),
                "reason": "pending_factor_missing_pre_close",
            }
            for row in rows[: max(0, int(sample_limit or 0))]
        ]
        return {
            "status": "partial" if rows else "success",
            "totals": {
                "pending_factors": len(rows),
                "pending_instruments": len(pending_ids),
                "pending_cash_events": int(cash_events),
            },
            "instrument_ids": pending_ids,
            "samples": samples,
        }

    # ------------------------------------------------------------------
    # Read-only repository forwarding helpers for API routes (Wave 2)
    # ------------------------------------------------------------------

    def _ca_repo(self) -> Any:
        return _resolve_narrow_repo(
            self.db_ops, "corporate_action_repo", self._explicit_corporate_action_repo
        )

    async def get_adjustment_factors(
        self,
        instrument_id: str,
        start_date: Any = None,
        end_date: Any = None,
    ) -> List[Dict[str, Any]]:
        """Read legacy/composite adjustment factors."""
        return await self._ca_repo().get_adjustment_factors(
            instrument_id, start_date, end_date
        )

    async def get_canonical_adjustment_factors(
        self,
        instrument_id: str,
        series_version: str,
    ) -> List[Dict[str, Any]]:
        """Read versioned canonical adjustment factors."""
        return await self._ca_repo().get_canonical_adjustment_factors(
            instrument_id, series_version
        )

    async def get_tdx_audit_factors(self, **kwargs: Any) -> Dict[str, Any]:
        """Forward paginated TDX audit-factor read query."""
        return await self._ca_repo().get_tdx_audit_factors(**kwargs)

    async def get_adjustment_factor_observations(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward adjustment-factor observations read query."""
        return await self._ca_repo().get_adjustment_factor_observations(**kwargs)

    async def get_corporate_action_observations(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward corporate-action observations read query."""
        return await self._ca_repo().get_corporate_action_observations(**kwargs)

    async def get_corporate_action_instrument_status_page(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward corporate-action instrument status read query."""
        return await self._ca_repo().get_corporate_action_instrument_status_page(
            **kwargs
        )

    async def get_corporate_action_effective_date_evidence(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward effective-date evidence read query."""
        return await self._ca_repo().get_corporate_action_effective_date_evidence(
            **kwargs
        )

    async def get_corporate_action_resolution_states(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward resolution-states read query."""
        return await self._ca_repo().get_corporate_action_resolution_states(
            **kwargs
        )

    async def get_corporate_action_document_bundle(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward document-artifact bundle read query."""
        return await self._ca_repo().get_corporate_action_document_bundle(**kwargs)

    async def get_corporate_action_llm_analyses(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward LLM analyses read query."""
        return await self._ca_repo().get_corporate_action_llm_analyses(**kwargs)

    async def get_corporate_action_review_queue(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward review-queue read query."""
        return await self._ca_repo().get_corporate_action_review_queue(**kwargs)

    async def get_corporate_action_resolution_reviews(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward resolution-reviews read query."""
        return await self._ca_repo().get_corporate_action_resolution_reviews(
            **kwargs
        )

    async def get_corporate_action_resolved_terms_page(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward resolved-terms read query."""
        return await self._ca_repo().get_corporate_action_resolved_terms_page(
            **kwargs
        )

    async def get_canonical_adjustment_factor_page(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward canonical adjustment-factor page read query."""
        return await self._ca_repo().get_canonical_adjustment_factor_page(**kwargs)

    async def get_adjustment_factor_series_quality(
        self, series_version: str
    ) -> Optional[Dict[str, Any]]:
        """Forward canonical series quality query."""
        return await self._ca_repo().get_adjustment_factor_series_quality(
            series_version
        )

    async def get_adjustment_factor_decision_page(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        """Forward canonical source-selection decision page query."""
        return await self._ca_repo().get_adjustment_factor_decision_page(**kwargs)
