"""FX master data, sync, calendar governance, derivation, and quality services."""

from __future__ import annotations

import logging
import math
import time
from datetime import date, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time

try:
    import holidays as _holidays
except Exception:  # pragma: no cover - optional dependency fallback
    _holidays = None

from .models import (
    FX_CALENDAR_VERSION,
    FX_DERIVATION_VERSION,
    FX_SYNC_VERSION,
    FxDownloadScope,
    FxObservation,
    FxProvider,
    FxSeries,
    FxUniverseSelector,
    _as_date,
    _coerce_bool,
    _hash_payload,
    _json_dumps,
    _normalize_values,
    default_fx_currencies,
    default_fx_instruments,
    default_fx_series,
)
from .providers import build_configured_fx_provider
from .repository import FxStorageManager

logger = logging.getLogger(__name__)


class FxMasterDataService:
    def __init__(self, storage: FxStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = module_cfg

    def sync(self) -> Dict[str, Any]:
        started = time.monotonic()
        logger.info("[FX][master_sync] start")
        counts = {
            "currencies": 0,
            "instruments": 0,
            "series": 0,
            "source_manifests": 0,
            "derivations": 0,
        }
        for item in default_fx_currencies(self.module_cfg):
            self.storage.upsert_currency(item)
            counts["currencies"] += 1
        for item in default_fx_instruments(self.module_cfg):
            self.storage.upsert_instrument(item)
            counts["instruments"] += 1
        for item in default_fx_series(self.module_cfg):
            self.storage.upsert_series(item)
            counts["series"] += 1
        sources = self.module_cfg.get("sources") or {}
        preferred = sources.get("preferred_order") or []
        for priority, source_profile in enumerate(preferred):
            payload = sources.get(source_profile)
            if isinstance(payload, Mapping):
                self.storage.upsert_source_manifest(source_profile, payload, priority=priority)
                counts["source_manifests"] += 1
        for item in self.module_cfg.get("derivations") or []:
            if isinstance(item, Mapping):
                self.storage.upsert_derivation(item)
                counts["derivations"] += 1
        logger.info("[FX][master_sync] complete counts=%s elapsed=%.2fs", counts, time.monotonic() - started)
        return {
            "status": "success",
            "domain": "fx_market_data",
            "counts": counts,
            "warnings": [],
        }


class FxRateSyncService:
    def __init__(
        self,
        storage: FxStorageManager,
        research_config: ResearchConfig,
        providers: Optional[Mapping[str, FxProvider]] = None,
    ):
        self.storage = storage
        self.research_config = research_config
        self.module_cfg = research_config.modules.get("fx_market_data", {})
        self.providers = dict(providers or {})

    def sync(
        self,
        *,
        scope_id: Optional[str] = None,
        scope_ids: Optional[Sequence[str]] = None,
        series_ids: Optional[Sequence[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        started = time.monotonic()
        logger.info(
            "[FX][rate_sync] start scope_id=%s scope_ids=%s series_ids=%s start=%s end=%s dry_run=%s",
            scope_id,
            list(scope_ids or []),
            list(series_ids or []),
            start_date,
            end_date,
            dry_run,
        )
        selection = FxUniverseSelector(self.module_cfg, self.storage).resolve(
            scope_id=scope_id,
            scope_ids=scope_ids,
            series_ids=series_ids,
        )
        if selection.blockers:
            logger.warning(
                "[FX][rate_sync] blocked during universe selection blockers=%s warnings=%s requested=%s",
                selection.blockers,
                selection.warnings,
                selection.as_dict().get("requested"),
            )
            return {
                "status": "blocked",
                "domain": "fx_market_data",
                "scope_selection": selection.as_dict(),
                "blockers": selection.blockers,
                "warnings": selection.warnings,
                "dry_run": dry_run,
            }
        all_series = {
            row["series_id"]: FxSeries.from_dict(row)
            for row in self.storage.list_series(active_only=True)
        }
        selected_series = [all_series[sid] for sid in selection.series_ids if sid in all_series]
        by_source: Dict[str, List[FxSeries]] = {}
        for item in selected_series:
            by_source.setdefault(item.source_profile, []).append(item)
        logger.info(
            "[FX][rate_sync] universe resolved series=%s sources=%s dry_run=%s",
            selection.series_ids,
            {source: [item.series_id for item in group] for source, group in by_source.items()},
            dry_run,
        )
        run_id = None
        if not dry_run:
            run_id = self.storage.start_ingestion_run(
                job_name="fx_rate_sync",
                source=",".join(sorted(by_source)),
                mode="dry_run" if dry_run else "write",
                metadata={"scope_selection": selection.as_dict(), "start_date": start_date, "end_date": end_date},
            )
            logger.info("[FX][rate_sync] ingestion run started run_id=%s sources=%s", run_id, sorted(by_source))
        totals = {
            "inserted": 0,
            "updated": 0,
            "unchanged": 0,
            "changelog_written": 0,
            "failed": 0,
        }
        source_results: List[Dict[str, Any]] = []
        sources_cfg = self.module_cfg.get("sources") or {}
        status = "success"
        blockers: List[str] = []
        warnings: List[str] = []
        for source_profile, group in sorted(by_source.items()):
            source_started = time.monotonic()
            logger.info(
                "[FX][rate_sync] source start source_profile=%s series=%s start=%s end=%s dry_run=%s",
                source_profile,
                [item.series_id for item in group],
                start_date,
                end_date,
                dry_run,
            )
            provider = self.providers.get(source_profile)
            if provider is None:
                provider = build_configured_fx_provider(source_profile, sources_cfg.get(source_profile, {}))
            result = provider.fetch(series=group, start_date=start_date, end_date=end_date, dry_run=dry_run)
            logger.info(
                "[FX][rate_sync] source fetched source_profile=%s status=%s observations=%s blockers=%s warnings=%s elapsed=%.2fs",
                source_profile,
                result.status,
                len(result.observations),
                result.blockers,
                result.warnings,
                time.monotonic() - source_started,
            )
            if result.blockers:
                blockers.extend(result.blockers)
                status = "blocked"
            warnings.extend(result.warnings)
            write_counts = {
                "inserted": 0,
                "updated": 0,
                "unchanged": 0,
                "changelog_written": 0,
            }
            if result.status == "success" and not dry_run:
                total_observations = len(result.observations)
                for index, observation in enumerate(result.observations, start=1):
                    observation = FxObservation(**{**observation.as_dict(), "ingestion_run_id": run_id})
                    write_stats = self.storage.upsert_observation(observation, return_stats=True)
                    outcome = str(write_stats["outcome"])
                    write_counts[outcome] += 1
                    totals[outcome] += 1
                    write_counts["changelog_written"] += int(
                        write_stats.get("changelog_written", 0) or 0
                    )
                    totals["changelog_written"] += int(
                        write_stats.get("changelog_written", 0) or 0
                    )
                    if index % 1000 == 0 or index == total_observations:
                        logger.info(
                            "[FX][rate_sync] write progress source_profile=%s written=%s/%s write_counts=%s totals=%s",
                            source_profile,
                            index,
                            total_observations,
                            write_counts,
                            totals,
                        )
            logger.info(
                "[FX][rate_sync] source complete source_profile=%s status=%s write_counts=%s elapsed=%.2fs",
                source_profile,
                result.status,
                write_counts,
                time.monotonic() - source_started,
            )
            source_results.append({
                "source_profile": source_profile,
                "status": result.status,
                "series_ids": [item.series_id for item in group],
                "write_counts": write_counts,
                "warnings": result.warnings,
                "blockers": result.blockers,
                "metadata": result.metadata,
            })
        if run_id is not None:
            self.storage.finish_ingestion_run(
                run_id,
                status=status,
                metadata={"totals": totals, "source_results": source_results, "blockers": blockers, "warnings": warnings},
            )
            logger.info("[FX][rate_sync] ingestion run finished run_id=%s status=%s totals=%s", run_id, status, totals)
        logger.info(
            "[FX][rate_sync] complete status=%s totals=%s blockers=%s warnings=%s dry_run=%s elapsed=%.2fs",
            status,
            totals,
            blockers,
            warnings,
            dry_run,
            time.monotonic() - started,
        )
        return {
            "status": status,
            "domain": "fx_market_data",
            "run_id": run_id,
            "scope_selection": selection.as_dict(),
            "source_results": source_results,
            "totals": totals,
            "blockers": blockers,
            "warnings": warnings,
            "dry_run": dry_run,
        }


class FxCalendarGovernanceService:
    def __init__(self, storage: FxStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = module_cfg

    def run(
        self,
        *,
        source_profiles: Optional[Sequence[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        started_at = time.monotonic()
        sources = self.module_cfg.get("sources") or {}
        profiles = _normalize_values(source_profiles) or [
            key for key, value in sources.items()
            if isinstance(value, Mapping) and key != "preferred_order"
        ]
        start = _as_date(start_date) or get_shanghai_time().date()
        end = _as_date(end_date) or start
        if end < start:
            logger.warning("[FX][calendar_governance] blocked invalid date range start=%s end=%s", start_date, end_date)
            return {"status": "blocked", "blockers": ["invalid_date_range"], "warnings": []}
        total_days = (end - start).days + 1
        logger.info(
            "[FX][calendar_governance] start profiles=%s start=%s end=%s days=%s dry_run=%s",
            profiles,
            start.isoformat(),
            end.isoformat(),
            total_days,
            dry_run,
        )
        calendar_cfg = self.module_cfg.get("calendar") or {}
        default_timezone = str(calendar_cfg.get("default_timezone") or "Asia/Shanghai")
        rows = 0
        status_counts: Dict[str, int] = {}
        day = start
        while day <= end:
            for profile in profiles:
                source_cfg = sources.get(profile) or {}
                if not isinstance(source_cfg, Mapping):
                    source_cfg = {}
                timezone = str(source_cfg.get("timezone") or default_timezone)
                policy = self._calendar_policy(profile, source_cfg, calendar_cfg)
                observed_rows = self.storage.get_observations(
                    source_profile=profile,
                    start_date=day.isoformat(),
                    end_date=day.isoformat(),
                )
                observed_count = len(observed_rows)
                expected_publication_day, calendar_reason = self._is_expected_publication_day(
                    day,
                    profile=profile,
                    policy=policy,
                    source_cfg=source_cfg,
                    calendar_cfg=calendar_cfg,
                    observed_count=observed_count,
                    as_of_date=end,
                )
                is_publication_day = expected_publication_day or observed_count > 0
                status = self._publication_status(
                    expected_publication_day=expected_publication_day,
                    observed_count=observed_count,
                )
                quality_flag = self._calendar_quality_flag(status, calendar_cfg)
                status_counts[status] = status_counts.get(status, 0) + 1
                metadata = {
                    "calendar_version": FX_CALENDAR_VERSION,
                    "calendar_policy": policy,
                    "calendar_reason": calendar_reason,
                    "expected_publication_day": expected_publication_day,
                    "source_observation_count": observed_count,
                    "source_observation_series_ids": sorted({str(row.get("series_id") or "") for row in observed_rows if row.get("series_id")}),
                }
                if not dry_run:
                    self.storage.upsert_calendar_day(
                        source_profile=profile,
                        calendar_date=day.isoformat(),
                        is_publication_day=is_publication_day,
                        timezone=timezone,
                        publication_status=status,
                        quality_flag=quality_flag,
                        metadata=metadata,
                    )
                rows += 1
                if rows % 1000 == 0:
                    logger.info(
                        "[FX][calendar_governance] progress rows=%s current_date=%s status_counts=%s dry_run=%s",
                        rows,
                        day.isoformat(),
                        status_counts,
                        dry_run,
                    )
            day += timedelta(days=1)
        logger.info(
            "[FX][calendar_governance] complete rows=%s status_counts=%s profiles=%s start=%s end=%s dry_run=%s elapsed=%.2fs",
            rows,
            status_counts,
            profiles,
            start.isoformat(),
            end.isoformat(),
            dry_run,
            time.monotonic() - started_at,
        )
        return {
            "status": "success",
            "domain": "fx_calendar_governance",
            "rows": rows,
            "status_counts": status_counts,
            "source_profiles": profiles,
            "dry_run": dry_run,
            "warnings": [],
        }

    def effective_stale_lag_days(
        self,
        *,
        source_profile: str,
        as_of_date: date,
        configured_lag_days: int,
    ) -> int:
        """Return calendar-day stale lag, extended by weekday source holidays.

        Weekends stay inside the configured calendar-day budget. Public or
        configured holidays that fall on weekdays delay official publication and
        therefore extend the allowed lag by one day each.
        """
        configured = max(int(configured_lag_days), 0)
        if configured <= 0:
            return configured
        extra = self.count_weekday_holidays(
            source_profile=source_profile,
            start_date=as_of_date - timedelta(days=configured),
            end_date=as_of_date,
        )
        return configured + extra

    def count_weekday_holidays(
        self,
        *,
        source_profile: str,
        start_date: date,
        end_date: date,
    ) -> int:
        if end_date < start_date:
            return 0
        sources = self.module_cfg.get("sources") or {}
        source_cfg = sources.get(source_profile) or {}
        if not isinstance(source_cfg, Mapping):
            source_cfg = {}
        calendar_cfg = self.module_cfg.get("calendar") or {}
        if not isinstance(calendar_cfg, Mapping):
            calendar_cfg = {}
        policy = self._calendar_policy(source_profile, source_cfg, calendar_cfg).strip().lower()
        configured = self._configured_holidays(source_profile, source_cfg, calendar_cfg)
        extra = 0
        day = start_date
        while day <= end_date:
            if day.weekday() < 5:
                iso = day.isoformat()
                if iso in configured or self._public_holiday_reason(day, policy):
                    extra += 1
            day += timedelta(days=1)
        return extra

    def _calendar_policy(
        self,
        profile: str,
        source_cfg: Mapping[str, Any],
        calendar_cfg: Mapping[str, Any],
    ) -> str:
        policy = source_cfg.get("calendar_policy")
        if isinstance(policy, Mapping):
            policy = policy.get("policy")
        if not policy:
            source_calendar = source_cfg.get("calendar")
            if isinstance(source_calendar, Mapping):
                policy = source_calendar.get("policy")
        if not policy:
            policy = (calendar_cfg.get("source_policies") or {}).get(profile)
        return str(policy or calendar_cfg.get("default_policy") or "weekday_except_configured_holidays")

    def _configured_holidays(
        self,
        profile: str,
        source_cfg: Mapping[str, Any],
        calendar_cfg: Mapping[str, Any],
    ) -> set[str]:
        holidays: set[str] = set()
        global_holidays = calendar_cfg.get("holiday_dates")
        if isinstance(global_holidays, Mapping):
            holidays.update(_normalize_values(global_holidays.get(profile)))
        elif global_holidays:
            holidays.update(_normalize_values(global_holidays))
        source_calendar = source_cfg.get("calendar")
        if isinstance(source_calendar, Mapping):
            holidays.update(_normalize_values(source_calendar.get("holiday_dates")))
        holidays.update(_normalize_values(source_cfg.get("holiday_dates")))
        return holidays

    def _is_expected_publication_day(
        self,
        day: date,
        *,
        profile: str,
        policy: str,
        source_cfg: Mapping[str, Any],
        calendar_cfg: Mapping[str, Any],
        observed_count: int,
        as_of_date: Optional[date] = None,
    ) -> tuple[bool, str]:
        normalized_policy = policy.strip().lower()
        if normalized_policy in {"manual_import", "observed_only"}:
            return observed_count > 0, "manual_observed_only" if observed_count else "manual_not_scheduled"
        if day.weekday() >= 5:
            return False, "weekend"
        if day.isoformat() in self._configured_holidays(
            profile,
            source_cfg,
            calendar_cfg,
        ):
            return False, "configured_holiday"
        public_holiday_reason = self._public_holiday_reason(day, normalized_policy)
        if public_holiday_reason:
            return False, public_holiday_reason
        lag_days = int(source_cfg.get("calendar_lag_days") or 0)
        effective_as_of = as_of_date or get_shanghai_time().date()
        if lag_days > 0 and observed_count == 0 and day > effective_as_of - timedelta(days=lag_days):
            return False, "within_publication_lag"
        if normalized_policy in {
            "weekday_24x5",
            "weekday_except_configured_holidays",
            "china_business_day_configured_holidays",
            "us_business_day_configured_holidays",
            "euro_business_day_configured_holidays",
        }:
            return True, "policy_weekday"
        return True, "default_weekday"

    @staticmethod
    def _public_holiday_reason(day: date, normalized_policy: str) -> str:
        if _holidays is None:
            return ""
        country_code = ""
        if normalized_policy == "china_business_day_configured_holidays":
            country_code = "CN"
        elif normalized_policy == "us_business_day_configured_holidays":
            country_code = "US"
        elif normalized_policy == "euro_business_day_configured_holidays":
            country_code = "ECB"
        if not country_code:
            return ""
        try:
            calendar = _holidays.financial_holidays(country_code, years=[day.year]) if country_code == "ECB" else _holidays.CountryHoliday(country_code, years=[day.year])
            holiday_name = calendar.get(day)
        except Exception:
            logger.warning("[FX][calendar_governance] holidays lookup failed policy=%s date=%s", normalized_policy, day)
            return ""
        if not holiday_name:
            return ""
        return f"public_holiday:{country_code}:{holiday_name}"

    @staticmethod
    def _publication_status(*, expected_publication_day: bool, observed_count: int) -> str:
        if observed_count > 0 and expected_publication_day:
            return "observed"
        if observed_count > 0 and not expected_publication_day:
            return "observed_on_non_publication_day"
        if expected_publication_day:
            return "missing_expected_observation"
        return "expected_non_publication"

    @staticmethod
    def _calendar_quality_flag(status: str, calendar_cfg: Mapping[str, Any]) -> str:
        if status == "expected_non_publication":
            return str(calendar_cfg.get("expected_non_publication_quality_flag") or status)
        return status


class FxDerivationService:
    def __init__(self, storage: FxStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = module_cfg

    def run(
        self,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        started = time.monotonic()
        derivations = self.storage.list_derivations(enabled_only=True)
        all_series = {row["series_id"]: row for row in self.storage.list_series(active_only=False)}
        start = _as_date(start_date)
        end = _as_date(end_date)
        if start is None or end is None:
            available_dates = self._available_dates_for_derivations(derivations)
            if not available_dates:
                return {"status": "success", "domain": "fx_derivation_sync", "derived": 0, "gaps": [], "dry_run": dry_run}
            start = start or min(available_dates)
            end = end or max(available_dates)
        logger.info(
            "[FX][derivation_sync] start derivations=%s start=%s end=%s dry_run=%s",
            len(derivations),
            start,
            end,
            dry_run,
        )
        totals = {
            "inserted": 0,
            "updated": 0,
            "unchanged": 0,
            "changelog_written": 0,
            "gaps": 0,
        }
        gaps: List[Dict[str, Any]] = []
        processed = 0
        for derivation in derivations:
            derived_series_id = str(derivation.get("derived_series_id") or "").upper()
            eligible_dates = self._eligible_dates_for_derivation(derivation, start, end)
            logger.info(
                "[FX][derivation_sync] derivation start derived_series_id=%s eligible_dates=%s start=%s end=%s dry_run=%s",
                derived_series_id,
                len(eligible_dates),
                start,
                end,
                dry_run,
            )
            for obs_date in eligible_dates:
                result = self._derive_one(derivation, obs_date, all_series)
                if result is None:
                    gaps.append({"derived_series_id": derived_series_id, "observation_date": obs_date})
                    totals["gaps"] += 1
                    if not dry_run:
                        self.storage.record_quality_issue(
                            series_id=derived_series_id,
                            observation_date=obs_date,
                            issue_type="derivation_gap",
                            severity="warning",
                            details={"derivation": derivation},
                        )
                    continue
                if dry_run:
                    totals["inserted"] += 1
                    continue
                observation, derivation_payload = result
                write_stats = self.storage.upsert_observation(observation, return_stats=True)
                outcome = str(write_stats["outcome"])
                totals[outcome] += 1
                totals["changelog_written"] += int(
                    write_stats.get("changelog_written", 0) or 0
                )
                self._upsert_derivation_observation(derivation_payload)
                processed += 1
                if processed % 1000 == 0:
                    logger.info(
                        "[FX][derivation_sync] progress processed=%s totals=%s gaps=%s dry_run=%s",
                        processed,
                        totals,
                        len(gaps),
                        dry_run,
                    )
            logger.info(
                "[FX][derivation_sync] derivation complete derived_series_id=%s totals=%s gaps=%s dry_run=%s",
                derived_series_id,
                totals,
                len(gaps),
                dry_run,
            )
        status = "partial" if totals["gaps"] else "success"
        logger.info(
            "[FX][derivation_sync] complete status=%s totals=%s gaps=%s dry_run=%s elapsed=%.2fs",
            status,
            totals,
            len(gaps),
            dry_run,
            time.monotonic() - started,
        )
        return {"status": status, "domain": "fx_derivation_sync", "totals": totals, "gaps": gaps, "dry_run": dry_run}

    def _available_dates_for_derivations(self, derivations: Sequence[Mapping[str, Any]]) -> List[date]:
        dates: set[date] = set()
        for derivation in derivations:
            source_ids = derivation.get("source_series_ids") or []
            for sid in source_ids:
                for row in self.storage.get_observations(series_id=sid):
                    parsed = _as_date(row["observation_date"])
                    if parsed:
                        dates.add(parsed)
        return sorted(dates)

    def _eligible_dates_for_derivation(
        self,
        derivation: Mapping[str, Any],
        start: date,
        end: date,
    ) -> List[str]:
        """Return dates where every source series has an observation available.

        FX derivations are downstream of governed publication calendars. A missing
        weekend or source holiday is not a derivation gap; only dates where the
        source set is jointly observable should be materialized.
        """
        source_ids = [str(sid).upper() for sid in derivation.get("source_series_ids") or []]
        if not source_ids:
            return []
        common_dates: Optional[set[str]] = None
        for sid in source_ids:
            source_dates = {
                str(row["observation_date"])
                for row in self.storage.get_observations(
                    series_id=sid,
                    start_date=start.isoformat(),
                    end_date=end.isoformat(),
                )
            }
            common_dates = source_dates if common_dates is None else common_dates & source_dates
            if not common_dates:
                return []
        return sorted(common_dates or [])

    def _derive_one(
        self,
        derivation: Mapping[str, Any],
        observation_date: str,
        all_series: Mapping[str, Mapping[str, Any]],
    ) -> Optional[tuple[FxObservation, Dict[str, Any]]]:
        derived_series_id = str(derivation["derived_series_id"]).upper()
        source_ids = list(derivation.get("source_series_ids") or [])
        max_lag = int(derivation.get("max_source_lag_days") or 0)
        source_obs: Dict[str, Dict[str, Any]] = {}
        for sid in source_ids:
            row = self.storage.get_latest_observation_on_or_before(
                series_id=sid,
                observation_date=observation_date,
                max_lag_days=max_lag,
            )
            if row is None:
                return None
            source_obs[sid] = row
        derived_series = all_series.get(derived_series_id) or self.storage.get_series(derived_series_id)
        if not derived_series:
            return None
        value = self._evaluate_formula(derived_series_id, source_obs)
        if value is None or not math.isfinite(value):
            return None
        source_payload = {
            sid: {
                "observation_date": row["observation_date"],
                "value": row["value"],
                "source_profile": row["source_profile"],
                "quality_flag": row["quality_flag"],
            }
            for sid, row in source_obs.items()
        }
        input_hash = _hash_payload(source_payload)
        observation = FxObservation(
            series_id=derived_series_id,
            observation_date=observation_date,
            value=value,
            base_currency=str(derived_series.get("base_currency") or ""),
            quote_currency=str(derived_series.get("quote_currency") or ""),
            quote_multiplier=float(derived_series.get("quote_multiplier") or 1.0),
            source_profile=str(derived_series.get("source_profile") or "fx_derived_cross"),
            quality_flag="derived",
            metadata={
                "derivation_version": FX_DERIVATION_VERSION,
                "formula": derivation.get("formula"),
                "source_observations": source_payload,
                "input_hash": input_hash,
            },
            raw_payload_hash=input_hash,
        )
        derivation_payload = {
            "derived_series_id": derived_series_id,
            "observation_date": observation_date,
            "source_observations": source_payload,
            "formula": derivation.get("formula") or "",
            "input_hash": input_hash,
            "quality_flag": "derived",
            "metadata": {"derivation_version": FX_DERIVATION_VERSION},
        }
        return observation, derivation_payload

    @staticmethod
    def _evaluate_formula(derived_series_id: str, source_obs: Mapping[str, Mapping[str, Any]]) -> Optional[float]:
        values = {sid: float(row["value"]) for sid, row in source_obs.items()}
        if derived_series_id == "FX.EUR_CNH.DERIVED.DAILY":
            return (
                values["FX.EUR_CNY.CFETS.MID.DAILY"]
                / values["FX.USD_CNY.CFETS.MID.DAILY"]
                * values["FX.USD_CNH.MARKET.SPOT.DAILY"]
            )
        if derived_series_id == "FX.JPY_CNH.DERIVED.DAILY":
            return (
                values["FX.JPY_CNY.CFETS.MID.DAILY"]
                / values["FX.USD_CNY.CFETS.MID.DAILY"]
                * values["FX.USD_CNH.MARKET.SPOT.DAILY"]
            )
        return None

    def _upsert_derivation_observation(self, payload: Mapping[str, Any]) -> None:
        now = get_shanghai_time().isoformat()
        with self.storage.get_connection() as conn:
            conn.execute(
                """
                INSERT INTO fx_derivation_observations (
                    derived_series_id, observation_date, source_observations_json,
                    formula, input_hash, quality_flag, metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(derived_series_id, observation_date) DO UPDATE SET
                    source_observations_json=excluded.source_observations_json,
                    formula=excluded.formula,
                    input_hash=excluded.input_hash,
                    quality_flag=excluded.quality_flag,
                    metadata_json=excluded.metadata_json,
                    updated_at=excluded.updated_at
                """,
                (
                    payload["derived_series_id"],
                    payload["observation_date"],
                    _json_dumps(payload["source_observations"]),
                    payload["formula"],
                    payload["input_hash"],
                    payload["quality_flag"],
                    _json_dumps(payload.get("metadata") or {}),
                    now,
                    now,
                ),
            )


class FxQualityService:
    def __init__(self, storage: FxStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = module_cfg

    def run(self, *, as_of_date: Optional[str] = None) -> Dict[str, Any]:
        from .read_service import FxReadService

        readiness = FxReadService(self.storage, self.module_cfg).readiness(as_of_date=as_of_date)
        issues = 0
        issue_counts = {
            "missing_or_stale": 0,
            "abnormal_jump": 0,
            "source_conflict": 0,
            "cross_market_basis_monitoring": 0,
            "invalid_quote_multiplier": 0,
            "derivation_gap": 0,
        }
        severity_counts = {"error": 0, "warning": 0}
        for blocker in readiness.get("blockers") or []:
            if blocker.startswith("missing_or_stale_fx_series:"):
                sid = blocker.split(":", 1)[1]
                self.storage.record_quality_issue(
                    series_id=sid,
                    observation_date=readiness["as_of_date"],
                    issue_type="missing_or_stale",
                    severity="error",
                    details={"blocker": blocker},
                )
                issues += 1
                issue_counts["missing_or_stale"] += 1
                severity_counts["error"] += 1
        for issue in self._check_invalid_quote_multipliers():
            self.storage.record_quality_issue(**issue)
            issues += 1
            issue_counts["invalid_quote_multiplier"] += 1
            severity_counts[str(issue.get("severity") or "warning")] = severity_counts.get(str(issue.get("severity") or "warning"), 0) + 1
        for issue in self._check_abnormal_jumps():
            self.storage.record_quality_issue(**issue)
            issues += 1
            issue_counts["abnormal_jump"] += 1
            severity_counts[str(issue.get("severity") or "warning")] = severity_counts.get(str(issue.get("severity") or "warning"), 0) + 1
        for issue in self._check_source_conflicts():
            self.storage.record_quality_issue(**issue)
            issues += 1
            issue_type = str(issue.get("issue_type") or "source_conflict")
            issue_counts[issue_type] = issue_counts.get(issue_type, 0) + 1
            severity_counts[str(issue.get("severity") or "warning")] = severity_counts.get(str(issue.get("severity") or "warning"), 0) + 1
        for issue in self._check_derivation_gaps(readiness["as_of_date"]):
            self.storage.record_quality_issue(**issue)
            issues += 1
            issue_counts["derivation_gap"] += 1
            severity_counts[str(issue.get("severity") or "warning")] = severity_counts.get(str(issue.get("severity") or "warning"), 0) + 1
        status = "blocked" if severity_counts.get("error", 0) else ("warning" if issues else "success")
        return {
            "status": status,
            "domain": "fx_quality_check",
            "issues_recorded": issues,
            "issue_counts": issue_counts,
            "severity_counts": severity_counts,
            "readiness": readiness,
        }

    def _check_invalid_quote_multipliers(self) -> List[Dict[str, Any]]:
        issues: List[Dict[str, Any]] = []
        for instrument in self.storage.list_instruments(active_only=True):
            multiplier = float(instrument.get("quote_multiplier") or 0)
            if multiplier > 0 and math.isfinite(multiplier):
                continue
            issues.append({
                "series_id": str(instrument.get("instrument_id") or ""),
                "observation_date": get_shanghai_time().date().isoformat(),
                "issue_type": "invalid_quote_multiplier",
                "severity": "error",
                "details": {
                    "instrument_id": instrument.get("instrument_id"),
                    "quote_multiplier": instrument.get("quote_multiplier"),
                },
            })
        return issues

    def _check_abnormal_jumps(self) -> List[Dict[str, Any]]:
        quality_cfg = self.module_cfg.get("quality") or {}
        threshold = float(quality_cfg.get("abnormal_jump_pct") or 0)
        if threshold <= 0:
            return []
        issues: List[Dict[str, Any]] = []
        for series in self.storage.list_series(active_only=True):
            sid = series["series_id"]
            previous: Optional[Dict[str, Any]] = None
            for row in self.storage.get_observations(series_id=sid):
                value = float(row.get("value") or 0)
                if previous is not None:
                    previous_value = float(previous.get("value") or 0)
                    if previous_value != 0:
                        jump_pct = abs(value / previous_value - 1.0)
                        if jump_pct > threshold:
                            issues.append({
                                "series_id": sid,
                                "observation_date": row["observation_date"],
                                "issue_type": "abnormal_jump",
                                "severity": "warning",
                                "details": {
                                    "previous_date": previous["observation_date"],
                                    "previous_value": previous_value,
                                    "value": value,
                                    "jump_pct": jump_pct,
                                    "threshold": threshold,
                                },
                            })
                previous = row
        return issues

    def _check_source_conflicts(self) -> List[Dict[str, Any]]:
        quality_cfg = self.module_cfg.get("quality") or {}
        tolerance = float(quality_cfg.get("source_conflict_tolerance_pct") or 0)
        basis_tolerance = float(quality_cfg.get("cross_market_basis_tolerance_pct") or tolerance)
        if tolerance <= 0:
            return []
        rows = self.storage.get_observations()
        grouped: Dict[tuple[str, str], List[Dict[str, Any]]] = {}
        for row in rows:
            instrument_id = str(row.get("instrument_id") or "")
            if not instrument_id:
                continue
            grouped.setdefault((instrument_id, row["observation_date"]), []).append(row)
        issues: List[Dict[str, Any]] = []
        for (instrument_id, obs_date), group in grouped.items():
            profiles = {row.get("source_profile") for row in group}
            if len(profiles) < 2:
                continue
            derived_rows = [
                row for row in group
                if str(row.get("quality_flag") or "") == "derived"
                or str(row.get("source_profile") or "") == "fx_derived_cross"
            ]
            direct_rows = [row for row in group if row not in derived_rows]
            if derived_rows and direct_rows and basis_tolerance > 0:
                baseline = derived_rows[0]
                baseline_value = float(baseline.get("value") or 0)
                if baseline_value == 0:
                    continue
                conflicts = []
                for row in direct_rows:
                    diff_pct = abs(float(row.get("value") or 0) / baseline_value - 1.0)
                    if diff_pct > basis_tolerance:
                        conflicts.append({
                            "series_id": row.get("series_id"),
                            "source_profile": row.get("source_profile"),
                            "value": row.get("value"),
                            "diff_pct": diff_pct,
                        })
                if conflicts:
                    issues.append({
                        "series_id": str(baseline.get("series_id") or instrument_id),
                        "observation_date": obs_date,
                        "issue_type": "cross_market_basis_monitoring",
                        "severity": "warning",
                        "details": {
                            "instrument_id": instrument_id,
                            "baseline": {
                                "series_id": baseline.get("series_id"),
                                "source_profile": baseline.get("source_profile"),
                                "value": baseline.get("value"),
                            },
                            "conflicts": conflicts,
                            "tolerance": basis_tolerance,
                            "monitoring_scope": "direct_market_vs_derived_cross",
                        },
                    })
                continue
            official_rows = [
                row for row in group
                if str(row.get("quality_flag") or "").startswith("official")
                or str(row.get("source_profile") or "").lower().find("official") >= 0
                or str(row.get("source_profile") or "").lower().find("cfets") >= 0
            ]
            baseline = official_rows[0] if official_rows else group[0]
            baseline_value = float(baseline.get("value") or 0)
            if baseline_value == 0:
                continue
            conflicts = []
            for row in group:
                diff_pct = abs(float(row.get("value") or 0) / baseline_value - 1.0)
                if diff_pct > tolerance:
                    conflicts.append({
                        "series_id": row.get("series_id"),
                        "source_profile": row.get("source_profile"),
                        "value": row.get("value"),
                        "diff_pct": diff_pct,
                    })
            if conflicts:
                issues.append({
                    "series_id": str(baseline.get("series_id") or instrument_id),
                    "observation_date": obs_date,
                    "issue_type": "source_conflict",
                    "severity": "warning",
                    "details": {
                        "instrument_id": instrument_id,
                        "baseline": {
                            "series_id": baseline.get("series_id"),
                            "source_profile": baseline.get("source_profile"),
                            "value": baseline.get("value"),
                        },
                        "conflicts": conflicts,
                        "tolerance": tolerance,
                    },
                })
        return issues

    def _check_derivation_gaps(self, as_of_date: str) -> List[Dict[str, Any]]:
        issues: List[Dict[str, Any]] = []
        for derivation in self.storage.list_derivations(enabled_only=True):
            derived_series_id = str(derivation.get("derived_series_id") or "").upper()
            if self.storage.get_latest_observation_on_or_before(
                series_id=derived_series_id,
                observation_date=as_of_date,
                max_lag_days=int(derivation.get("max_source_lag_days") or 0),
            ):
                continue
            missing_sources: List[str] = []
            for sid in derivation.get("source_series_ids") or []:
                if not self.storage.get_latest_observation_on_or_before(
                    series_id=sid,
                    observation_date=as_of_date,
                    max_lag_days=int(derivation.get("max_source_lag_days") or 0),
                ):
                    missing_sources.append(sid)
            issues.append({
                "series_id": derived_series_id,
                "observation_date": as_of_date,
                "issue_type": "derivation_gap",
                "severity": "warning",
                "details": {
                    "derived_series_id": derived_series_id,
                    "missing_source_series_ids": missing_sources,
                    "derivation": derivation,
                },
            })
        return issues
