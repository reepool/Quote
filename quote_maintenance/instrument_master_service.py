"""Authoritative service for A-share instrument master sync and governance orchestration.

Extracted from ``data_manager.py`` without importing ``data_manager``, ``api``,
``scheduler``, ``main``, ``utils.task_manager``, ``scripts``, ``tests``, or
``openspec``. Delisted A-share quote backfill lives in
``quote_maintenance.delisted_quote_backfill_service`` and is delegated here.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections import Counter
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Mapping, Optional, Set, Union

from instrument_master_governance import (
    AShareIndexPolicy,
    AShareStockPolicy,
    HKEXInstrumentPolicy,
    MasterGovernanceOrchestrator,
    MasterGovernanceRequirement,
    PolicyRegistry,
    SUPPORTED_MODES_BY_SCOPE,
)
from utils.config_manager import config_manager
from utils.date_utils import get_shanghai_time

from .delisted_quote_backfill_service import DelistedQuoteBackfillService
from .master_service_common import (
    MasterServiceBase,
    build_official_announcement_acquisition_service,
    coerce_date,
    date_from_any,
    date_text,
    parse_master_updated_at,
    read_instrument_master_snapshot,
)

im_logger = logging.getLogger("quote_maintenance.instrument_master")


class _PolicyHostAdapter:
    """Expose hook-aware master governance policy methods when no host is supplied."""

    def __init__(self, service: "InstrumentMasterService") -> None:
        self._service = service

    async def _build_fresh_master_governance_result(self, **kwargs: Any) -> Optional[Dict[str, Any]]:
        return await self._service._hook("_build_fresh_master_governance_result", self._service._build_fresh_master_governance_result)(**kwargs)

    async def sync_instrument_master(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return await self._service._hook("sync_instrument_master", self._service.sync_instrument_master)(*args, **kwargs)

    async def sync_index_master(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        handler = self._service.hooks.get("sync_index_master")
        if not callable(handler):
            raise RuntimeError("InstrumentMasterService requires hooks['sync_index_master'] or policy_host for a_share_index policy")
        return await handler(*args, **kwargs)

    async def sync_hkex_instrument_master(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        handler = self._service.hooks.get("sync_hkex_instrument_master")
        if not callable(handler):
            raise RuntimeError("InstrumentMasterService requires hooks['sync_hkex_instrument_master'] or policy_host for hkex_instrument policy")
        return await handler(*args, **kwargs)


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


class InstrumentMasterService(MasterServiceBase):
    """Manage A-share stock master governance, sync, and cross-market orchestration."""

    HOOK_NAMES = (
        "_get_instrument_master_sync_config", "_get_instrument_master_governance_config",
        "_get_master_governance_config", "_get_index_master_governance_config",
        "_get_hkex_instrument_master_sync_config", "_get_instrument_master_force_refresh_job_names",
        "_resolve_master_governance_exchanges", "_parse_master_updated_at",
        "_build_fresh_master_governance_result", "_build_master_governance_orchestrator",
        "_build_master_governance_requirements", "_get_instrument_master_snapshot",
        "_validate_instrument_master_with_pytdx", "_load_a_share_terminal_announcements",
        "_build_official_announcement_acquisition_service", "_coerce_date",
        "_gate_and_save_daily_quotes", "run_master_governance", "run_master_governance_for_job",
        "sync_instrument_master", "sync_index_master", "sync_hkex_instrument_master",
        "set_source_factory",
    )

    def __init__(
        self,
        db_ops: Any = None,
        *,
        instrument_repo: Any = None,
        calendar_repo: Any = None,
        daily_quote_repo: Any = None,
        source_factory: Any = None,
        source_factory_provider: Optional[Callable[[], Any]] = None,
        config: Any = None,
        data_config: Optional[Dict[str, Any]] = None,
        research_config: Any = None,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        policy_host: Any = None,
        delisted_backfill_service: Optional[DelistedQuoteBackfillService] = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        super().__init__(
            db_ops,
            source_factory=source_factory,
            source_factory_provider=source_factory_provider,
            config=config,
            data_config=data_config,
            research_config=research_config,
            hooks=hooks,
        )
        self._explicit_instrument_repo = instrument_repo
        self._explicit_calendar_repo = calendar_repo
        self._explicit_daily_quote_repo = daily_quote_repo
        self.instrument_repo = _resolve_narrow_repo(db_ops, "instrument_repo", instrument_repo)
        self.calendar_repo = _resolve_narrow_repo(db_ops, "calendar_repo", calendar_repo)
        self.daily_quote_repo = _resolve_narrow_repo(db_ops, "daily_quote_repo", daily_quote_repo)
        self._research_storage_provider = research_storage_provider
        self._policy_host = policy_host
        self._delisted_backfill_service = delisted_backfill_service

    def _get_delisted_backfill_service(self) -> DelistedQuoteBackfillService:
        shared_hooks = {k: self.hooks[k] for k in ("_gate_and_save_daily_quotes", "set_source_factory") if k in self.hooks}
        if self._delisted_backfill_service is None:
            self._delisted_backfill_service = DelistedQuoteBackfillService(
                self.db_ops, source_factory=self.source_factory,
                source_factory_provider=self._source_factory_provider, hooks=shared_hooks,
            )
        else:
            self._delisted_backfill_service.db_ops = self.db_ops
            self._delisted_backfill_service.source_factory = self.source_factory
            self._delisted_backfill_service.hooks.update(shared_hooks)
        return self._delisted_backfill_service

    def _get_sub_config(self, hook_name: str, key: str) -> Dict[str, Any]:
        hook = self.hooks.get(hook_name)
        if callable(hook):
            return hook()
        raw = self.data_config.get(key)
        if not isinstance(raw, dict):
            raw = self._get_config_nested(f"data_config.{key}", {})
        return dict(raw) if isinstance(raw, dict) else {"enabled": False}

    def _get_instrument_master_sync_config(self) -> Dict[str, Any]:
        """Return current A-share instrument master sync config with conservative defaults."""
        from utils.config_manager import config_manager

        a_share = list(config_manager.get_exchange_rules().a_share_exchanges)
        defaults = {
            'enabled': True, 'run_before_daily_update': True, 'skip_for_backfill': True,
            'continue_on_failure': True, 'timeout_sec': 180, 'freshness_threshold_hours': 48,
            'pytdx_validation_enabled': False, 'exchanges': a_share,
            'bse_delisting_check_enabled': True, 'bse_delisting_scan_days': 730,
            'bse_delisting_scan_max_pages': 30,
        }
        raw_config = self.data_config.get('instrument_master_sync')
        if not isinstance(raw_config, dict):
            raw_config = self._get_config_nested('data_config.instrument_master_sync', {})
        if isinstance(raw_config, dict):
            defaults.update(raw_config)
        return defaults

    def _get_instrument_master_governance_config(self) -> Dict[str, Any]:
        """Return shared master-governance config while preserving sync defaults."""
        sync_config = self._hook("_get_instrument_master_sync_config", self._get_instrument_master_sync_config)()
        defaults: Dict[str, Any] = {
            'enabled': sync_config.get('enabled', True),
            'reuse_fresh_master': True,
            'skip_for_backfill': sync_config.get('skip_for_backfill', True),
            'continue_on_failure': sync_config.get('continue_on_failure', True),
            'timeout_sec': sync_config.get('timeout_sec', 180),
            'freshness_threshold_hours': sync_config.get('freshness_threshold_hours', 48),
            'pytdx_validation_enabled': sync_config.get('pytdx_validation_enabled', False),
            'supported_exchanges': sync_config.get('exchanges', list(config_manager.get_exchange_rules().a_share_exchanges)),
            'force_refresh_job_names': ['daily_data_update', 'industry_standard_sync'],
            'current_job_names': [
                'daily_data_update', 'hk_daily_data_update', 'industry_shadow_sync',
                'industry_standard_sync', 'financial_summary_shadow_sync',
                'financial_statements_shadow_sync', 'shareholder_shadow_sync',
                'shareholder_incremental_sync', 'financial_disclosure_incremental_sync',
                'financial_disclosure_reconciliation_sync', 'analyst_forecast_shadow_sync',
                'research_report_shadow_sync', 'sentiment_event_shadow_sync',
                'technical_snapshot_refresh', 'risk_snapshot_rebuild',
                'valuation_history_rebuild', 'valuation_input_sync',
            ],
        }
        raw_config = self.data_config.get('instrument_master_governance')
        if not isinstance(raw_config, dict):
            raw_config = self._get_config_nested('data_config.instrument_master_governance', {})
        if isinstance(raw_config, dict):
            defaults.update(raw_config)
        return defaults

    def _get_master_governance_config(self) -> Dict[str, Any]:
        """Return modular master-governance config with legacy-compatible defaults."""
        legacy = self._hook("_get_instrument_master_governance_config", self._get_instrument_master_governance_config)()
        index_config = self._get_sub_config("_get_index_master_governance_config", "index_master_governance")
        hkex_config = self._get_sub_config("_get_hkex_instrument_master_sync_config", "hkex_instrument_master_sync")
        defaults: Dict[str, Any] = {
            'enabled': legacy.get('enabled', True),
            'policies': {
                'a_share_stock': {'enabled': legacy.get('enabled', True)},
                'a_share_index': {'enabled': index_config.get('enabled', False)},
                'hkex_instrument': {'enabled': hkex_config.get('enabled', False)},
            },
            'job_requirements': {},
        }
        raw_config = self.data_config.get('master_governance')
        if not isinstance(raw_config, dict):
            raw_config = self._get_config_nested('data_config.master_governance', {})
        if isinstance(raw_config, dict):
            merged = dict(defaults)
            merged.update({k: v for k, v in raw_config.items() if k not in {'policies', 'job_requirements'}})
            policies = dict(defaults['policies'])
            for scope, scope_config in (raw_config.get('policies') or {}).items():
                if isinstance(scope_config, dict):
                    policies[str(scope)] = {**policies.get(str(scope), {}), **scope_config}
            merged['policies'] = policies
            merged['job_requirements'] = raw_config.get('job_requirements') or {}
            return merged
        return defaults

    def _build_master_governance_orchestrator(self) -> MasterGovernanceOrchestrator:
        """Create a modular governance orchestrator bound to the policy host."""
        legacy_config = self._hook("_get_instrument_master_governance_config", self._get_instrument_master_governance_config)()
        index_config = self._get_sub_config("_get_index_master_governance_config", "index_master_governance")
        hkex_config = self._get_sub_config("_get_hkex_instrument_master_sync_config", "hkex_instrument_master_sync")
        host = self._policy_host if self._policy_host is not None else _PolicyHostAdapter(self)
        registry = PolicyRegistry([
            AShareStockPolicy(host, legacy_config),
            AShareIndexPolicy(host, index_config),
            HKEXInstrumentPolicy(host, hkex_config),
        ])
        modular_config = self._hook("_get_master_governance_config", self._get_master_governance_config)()
        return MasterGovernanceOrchestrator(registry=registry, policy_config=modular_config.get('policies') or {})

    def _build_master_governance_requirements(
        self,
        *,
        job_name: str,
        exchanges: Optional[List[str]],
        instrument_types: Optional[List[str]] = None,
        job_type: str = 'current',
        target_date: Optional[date] = None,
        force_refresh: bool = False,
        include_pytdx_validation: Optional[bool] = None,
        timeout_sec: Optional[int] = None,
        freshness_threshold_hours: Optional[float] = None,
        continue_on_failure: Optional[bool] = None,
    ) -> List[MasterGovernanceRequirement]:
        """Resolve explicit modular requirements, falling back to legacy policy."""
        modular_config = self._hook("_get_master_governance_config", self._get_master_governance_config)()
        legacy_config = self._hook("_get_instrument_master_governance_config", self._get_instrument_master_governance_config)()
        if not modular_config.get('enabled', True):
            return []

        default_continue = continue_on_failure if continue_on_failure is not None else legacy_config.get('continue_on_failure', True)
        configured_requirements = (modular_config.get('job_requirements') or {}).get(job_name)
        resolved_runtime_exchanges = self._hook("_resolve_master_governance_exchanges", self._resolve_master_governance_exchanges)(exchanges)
        requested_runtime_types = {str(item).lower() for item in (instrument_types or []) if str(item).strip()}
        local_today = get_shanghai_time().date()
        historical_job = job_type in {'historical', 'backfill', 'point_in_time'} or (target_date is not None and target_date < local_today)

        if configured_requirements:
            requirements: List[MasterGovernanceRequirement] = []
            for raw in configured_requirements:
                requirement = MasterGovernanceRequirement.from_config(
                    raw, job_name=job_name, job_type=job_type,
                    target_date=target_date, default_continue_on_error=default_continue,
                )
                if requested_runtime_types and not (set(requirement.instrument_types) & requested_runtime_types):
                    continue
                if resolved_runtime_exchanges:
                    scoped = [ex for ex in requirement.exchanges if ex in set(resolved_runtime_exchanges)]
                    if not scoped:
                        continue
                    requirement = replace(requirement, exchanges=scoped)
                if historical_job and legacy_config.get('skip_for_backfill', True) and not force_refresh:
                    requirement = replace(requirement, mode='skip_for_backfill')
                elif force_refresh and 'force_refresh' in SUPPORTED_MODES_BY_SCOPE.get(requirement.scope, set()):
                    requirement = replace(requirement, mode='force_refresh')
                if timeout_sec is not None:
                    requirement = replace(requirement, timeout_sec=timeout_sec)
                requirements.append(requirement)
            return requirements

        resolved_exchanges = resolved_runtime_exchanges
        requested_types = {str(item).lower() for item in (instrument_types or ['stock']) if str(item).strip()}

        def _mode(default_force: bool = False) -> str:
            if historical_job and legacy_config.get('skip_for_backfill', True) and not force_refresh:
                return 'skip_for_backfill'
            return 'force_refresh' if (force_refresh or default_force) else 'freshness_gated'

        force_refresh_job_names = self._hook("_get_instrument_master_force_refresh_job_names", self._get_instrument_master_force_refresh_job_names)()
        default_force = job_name in force_refresh_job_names and not historical_job
        requirements = []
        a_share_allowed = set(config_manager.get_exchange_rules().a_share_exchanges)
        a_share_exchanges = [ex for ex in resolved_exchanges if ex in a_share_allowed]
        if a_share_exchanges and ('stock' in requested_types or not requested_types):
            requirements.append(MasterGovernanceRequirement(
                scope='a_share_stock', exchanges=a_share_exchanges, instrument_types=['stock'],
                mode=_mode(default_force), target_date=target_date, job_name=job_name,
                job_type=job_type, continue_on_error=bool(default_continue),
                timeout_sec=timeout_sec if timeout_sec is not None else legacy_config.get('timeout_sec'),
                freshness_threshold_hours=freshness_threshold_hours if freshness_threshold_hours is not None else legacy_config.get('freshness_threshold_hours'),
                include_pytdx_validation=include_pytdx_validation if include_pytdx_validation is not None else legacy_config.get('pytdx_validation_enabled', False),
                legacy_fallback=True,
            ))

        index_config = self._get_sub_config("_get_index_master_governance_config", "index_master_governance")
        index_exchanges = [ex for ex in resolved_exchanges if ex in ('SSE', 'SZSE')]
        if index_exchanges and 'index' in requested_types and index_config.get('enabled', False) and index_config.get('run_before_daily_update', True):
            requirements.append(MasterGovernanceRequirement(
                scope='a_share_index', exchanges=index_exchanges, instrument_types=['index'],
                mode=_mode(False), target_date=target_date, job_name=job_name, job_type=job_type,
                continue_on_error=bool(index_config.get('continue_on_failure', default_continue)),
                timeout_sec=index_config.get('timeout_sec'),
                freshness_threshold_hours=index_config.get('freshness_threshold_hours'),
                legacy_fallback=True,
            ))

        hkex_config = self._get_sub_config("_get_hkex_instrument_master_sync_config", "hkex_instrument_master_sync")
        if 'HKEX' in resolved_exchanges and hkex_config.get('enabled', False):
            hkex_mode = 'skip_for_backfill' if _mode(False) == 'skip_for_backfill' else hkex_config.get('mode', 'audit_only')
            requirements.append(MasterGovernanceRequirement(
                scope='hkex_instrument', exchanges=['HKEX'], instrument_types=['stock'],
                mode=hkex_mode, target_date=target_date, job_name=job_name, job_type=job_type,
                continue_on_error=bool(hkex_config.get('continue_on_failure', default_continue)),
                timeout_sec=timeout_sec if timeout_sec is not None else hkex_config.get('timeout_sec'),
                legacy_fallback=True,
            ))
        return requirements

    async def run_master_governance(self, requirements: List[MasterGovernanceRequirement]) -> Dict[str, Any]:
        """Run modular master governance for explicit requirements."""
        orchestrator = self._hook("_build_master_governance_orchestrator", self._build_master_governance_orchestrator)()
        return await orchestrator.run(requirements)

    async def run_master_governance_for_job(
        self,
        *,
        job_name: str,
        exchanges: Optional[List[str]] = None,
        instrument_types: Optional[List[str]] = None,
        job_type: str = 'current',
        target_date: Optional[date] = None,
        force_refresh: bool = False,
        include_pytdx_validation: Optional[bool] = None,
        timeout_sec: Optional[int] = None,
        freshness_threshold_hours: Optional[float] = None,
        continue_on_failure: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Resolve and run master governance requirements for a business job."""
        requirements = self._hook("_build_master_governance_requirements", self._build_master_governance_requirements)(
            job_name=job_name, exchanges=exchanges, instrument_types=instrument_types,
            job_type=job_type, target_date=target_date, force_refresh=force_refresh,
            include_pytdx_validation=include_pytdx_validation, timeout_sec=timeout_sec,
            freshness_threshold_hours=freshness_threshold_hours, continue_on_failure=continue_on_failure,
        )
        if not requirements:
            started_at = get_shanghai_time()
            return {
                'status': 'skipped', 'action': 'skipped', 'reason': 'no_master_governance_requirements',
                'job_name': job_name, 'job_type': job_type,
                'started_at': started_at.isoformat(), 'finished_at': get_shanghai_time().isoformat(),
                'elapsed_sec': 0.0,
                'summary': {'exchanges': [], 'added_instruments': 0, 'deactivated_instruments': 0, 'active_count': 0},
                'exchanges': {}, 'children': [], 'warnings': [], 'errors': [],
            }
        result = await self._hook("run_master_governance", self.run_master_governance)(requirements)
        result['job_name'] = job_name
        result['job_type'] = job_type
        return result

    def _get_instrument_master_force_refresh_job_names(self) -> set[str]:
        """Return job names that must bypass local master freshness reuse."""
        config = self._hook("_get_instrument_master_governance_config", self._get_instrument_master_governance_config)()
        return {str(item).strip() for item in (config.get('force_refresh_job_names') or []) if str(item).strip()}

    def _resolve_master_governance_exchanges(self, exchanges: Optional[List[str]]) -> List[str]:
        """Resolve a job exchange list for master governance."""
        if exchanges:
            return list(exchanges)
        research_markets = getattr(self.research_config, 'markets', None)
        if research_markets:
            return list(research_markets)
        config = self._hook("_get_instrument_master_governance_config", self._get_instrument_master_governance_config)()
        return list(config.get('supported_exchanges') or config_manager.get_exchange_rules().a_share_exchanges)

    def _parse_master_updated_at(self, value: Optional[Any]) -> Optional[datetime]:
        return parse_master_updated_at(value)

    async def _build_fresh_master_governance_result(
        self,
        *,
        exchanges: List[str],
        freshness_threshold_hours: Optional[float],
        job_name: str,
        job_type: str,
        started_at: datetime,
        unsupported_exchanges: Optional[List[str]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return a fresh-governance payload when all supported exchanges are fresh."""
        if not exchanges or freshness_threshold_hours is None:
            return None
        from instrument_master_delisting import reusable_terminal_verifications

        terminal_verifications = await reusable_terminal_verifications(self.db_ops, exchanges, float(freshness_threshold_hours))
        if terminal_verifications is None:
            return None

        now = datetime.now()
        exchange_results: Dict[str, Dict[str, Any]] = {}
        active_count = 0
        warnings: List[str] = []
        get_snapshot = self._hook("_get_instrument_master_snapshot", self._get_instrument_master_snapshot)
        parse_updated_at = self._hook("_parse_master_updated_at", self._parse_master_updated_at)

        for exchange in exchanges:
            snapshot = await get_snapshot(exchange)
            latest = parse_updated_at(snapshot.get('freshness', {}).get('latest_updated_at'))
            freshness = dict(snapshot.get('freshness') or {})
            if latest is None:
                return None
            age_hours = (now - latest).total_seconds() / 3600
            freshness['age_hours'] = round(age_hours, 2)
            if age_hours > float(freshness_threshold_hours):
                return None

            active_count += int(snapshot.get('active_count', 0) or 0)
            terminal_verification = terminal_verifications[exchange]
            terminal_warnings = list(terminal_verification.get('warnings') or [])
            warnings.extend(f"{exchange}: {value}" for value in terminal_warnings)
            exchange_results[exchange] = {
                'status': 'warning' if terminal_warnings else 'fresh',
                'reason': 'master_data_within_freshness_window',
                'before': {},
                'after': {
                    'total_count': snapshot.get('total_count', 0),
                    'active_count': snapshot.get('active_count', 0),
                    'inactive_count': snapshot.get('inactive_count', 0),
                    'status_counts': snapshot.get('status_counts', {}),
                    'source_counts': snapshot.get('source_counts', {}),
                },
                'fetched_count': 0, 'source_usage': {}, 'added_count': 0, 'deactivated_count': 0,
                'added_samples': [], 'deactivated_samples': [], 'freshness': freshness,
                'pytdx_validation': None,
                'delisting_reconciliation': terminal_verification.get('summary') or {},
                'warnings': terminal_warnings, 'errors': [],
            }

        unsupported = list(unsupported_exchanges or [])
        for exchange in unsupported:
            warnings.append(f"{exchange}: unsupported market for instrument master governance")
        finished_at = get_shanghai_time()
        return {
            'status': 'warning' if warnings else 'fresh',
            'action': 'reused_fresh_master',
            'reason': 'master_data_within_freshness_window',
            'job_name': job_name, 'job_type': job_type,
            'started_at': started_at.isoformat(), 'finished_at': finished_at.isoformat(),
            'elapsed_sec': round((finished_at - started_at).total_seconds(), 3),
            'source_priority': ['local_freshness', 'exchange_official', 'baostock', 'akshare', 'pytdx_validation_only'],
            'exchanges': exchange_results, 'unsupported_exchanges': unsupported,
            'summary': {'exchanges': exchanges, 'added_instruments': 0, 'deactivated_instruments': 0, 'active_count': active_count},
            'warnings': warnings, 'errors': [],
        }

    async def ensure_instrument_master_fresh(
        self,
        exchanges: Optional[List[str]] = None,
        *,
        job_name: str = 'unknown',
        job_type: str = 'current',
        target_date: Optional[date] = None,
        force_refresh: bool = False,
        include_pytdx_validation: Optional[bool] = None,
        timeout_sec: Optional[int] = None,
        freshness_threshold_hours: Optional[float] = None,
        continue_on_failure: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Shared pre-run governance for current instrument master freshness."""
        started_at = get_shanghai_time()
        config = self._hook("_get_instrument_master_governance_config", self._get_instrument_master_governance_config)()
        if not config.get('enabled', True):
            return {
                'status': 'skipped', 'action': 'skipped', 'reason': 'disabled_by_config',
                'job_name': job_name, 'job_type': job_type,
                'started_at': started_at.isoformat(), 'finished_at': get_shanghai_time().isoformat(),
                'elapsed_sec': 0.0, 'exchanges': {}, 'unsupported_exchanges': [],
                'summary': {'exchanges': [], 'added_instruments': 0, 'deactivated_instruments': 0, 'active_count': 0},
                'warnings': [], 'errors': [],
            }

        resolved_exchanges = self._hook("_resolve_master_governance_exchanges", self._resolve_master_governance_exchanges)(exchanges)
        result = await self._hook("run_master_governance_for_job", self.run_master_governance_for_job)(
            job_name=job_name, exchanges=resolved_exchanges, instrument_types=['stock'],
            job_type=job_type, target_date=target_date, force_refresh=force_refresh,
            include_pytdx_validation=include_pytdx_validation, timeout_sec=timeout_sec,
            freshness_threshold_hours=freshness_threshold_hours, continue_on_failure=continue_on_failure,
        )
        if result.get('reason') == 'no_master_governance_requirements' and resolved_exchanges:
            unsupported_exchanges = list(resolved_exchanges)
            return {
                'status': 'skipped', 'action': 'skipped', 'reason': 'no_supported_exchange_in_update_scope',
                'job_name': job_name, 'job_type': job_type,
                'started_at': started_at.isoformat(), 'finished_at': get_shanghai_time().isoformat(),
                'elapsed_sec': 0.0, 'exchanges': {}, 'unsupported_exchanges': unsupported_exchanges,
                'summary': {'exchanges': [], 'added_instruments': 0, 'deactivated_instruments': 0, 'active_count': 0},
                'warnings': [f"{ex}: unsupported market for instrument master governance" for ex in unsupported_exchanges],
                'errors': [],
            }
        return result

    async def _get_instrument_master_snapshot(self, exchange: str) -> Dict[str, Any]:
        """Read a compact stock master snapshot for one exchange."""
        return await read_instrument_master_snapshot(self.db_ops, exchange, instrument_type="stock")

    def _summarize_instrument_source_usage(self, instruments: List[Dict[str, Any]]) -> Dict[str, int]:
        usage: Dict[str, int] = {}
        for instrument in instruments or []:
            source = str(instrument.get('source') or 'unknown')
            usage[source] = usage.get(source, 0) + 1
        return usage

    def _infer_stock_source_authority(self, instruments: List[Dict[str, Any]]) -> str:
        authorities = Counter(str(item.get('source_authority') or '') for item in instruments or [] if item.get('source_authority'))
        if authorities:
            return authorities.most_common(1)[0][0]
        source_usage = self._summarize_instrument_source_usage(instruments)
        if any(str(source).endswith('_official') or source == 'exchange_official' for source in source_usage):
            return 'official'
        if source_usage.get('baostock'):
            return 'baostock_fallback'
        if source_usage.get('akshare'):
            return 'akshare_fallback'
        return 'degraded'

    def _build_a_share_stock_metadata_rows(
        self,
        instruments: List[Dict[str, Any]],
        *,
        source_diagnostics: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        diagnostics = source_diagnostics or {}
        rows: List[Dict[str, Any]] = []
        for instrument in instruments or []:
            instrument_id = instrument.get('instrument_id')
            if not instrument_id:
                continue
            metadata = instrument.get('metadata') if isinstance(instrument.get('metadata'), dict) else {}
            rows.append({
                'instrument_id': instrument_id,
                'exchange': instrument.get('exchange'),
                'product_type': 'stock', 'research_scope': 'include',
                'canonical_instrument_id': instrument_id, 'is_canonical': True,
                'counter_currency': instrument.get('currency') or 'CNY',
                'official_lifecycle_source': instrument.get('official_lifecycle_source'),
                'source_url': instrument.get('source_url'),
                'raw_snapshot_hash': instrument.get('raw_snapshot_hash'),
                'parser_version': instrument.get('parser_version'),
                'metadata': {
                    **metadata,
                    'source_authority': instrument.get('source_authority'),
                    'selected_source': diagnostics.get('selected_source'),
                    'selected_source_authority': diagnostics.get('selected_source_authority'),
                    'fallback_sources': diagnostics.get('fallback_sources') or [],
                    'fallback_reason': diagnostics.get('fallback_reason'),
                },
            })
        return rows

    def _build_a_share_stock_discrepancy_rows(
        self,
        *,
        exchange: str,
        before: Dict[str, Any],
        instruments: List[Dict[str, Any]],
        source_diagnostics: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        diagnostics = source_diagnostics or {}
        authority = diagnostics.get('selected_source_authority') or self._infer_stock_source_authority(instruments)
        if authority not in {'official', 'official_with_fallback_fields'}:
            return []
        official_ids = {item.get('instrument_id') for item in instruments or [] if item.get('instrument_id')}
        rows: List[Dict[str, Any]] = []
        missing_ids = (before.get('active_ids') or set()) - official_ids if diagnostics.get('official_current_list_complete') else set()
        for instrument_id in sorted(missing_ids):
            rows.append({
                'instrument_id': instrument_id,
                'reason': 'official_current_list_missing_no_terminal_evidence',
                'source_authority': authority, 'exchange': exchange,
            })
            if len(rows) >= 500:
                break
        for instrument_id in diagnostics.get('fallback_only_ids') or []:
            rows.append({
                'instrument_id': instrument_id,
                'reason': 'fallback_current_list_only_not_admitted_without_official_evidence',
                'source_authority': authority, 'exchange': exchange,
            })
            if len(rows) >= 1000:
                break
        return rows

    async def _validate_instrument_master_with_pytdx(self, exchange: str, active_ids: Set[str]) -> Dict[str, Any]:
        """Compare pytdx current-list coverage without mutating authoritative fields."""
        result = {
            'status': 'skipped', 'source': 'pytdx', 'count': 0,
            'missing_in_db_count': 0, 'missing_in_pytdx_count': 0,
            'missing_in_db_samples': [], 'missing_in_pytdx_samples': [],
            'warnings': [], 'errors': [],
        }
        source_factory = await self._ensure_source_factory()
        pytdx_source = None
        if hasattr(source_factory, '_get_source_instance'):
            pytdx_source = source_factory._get_source_instance('pytdx', region='a_stock')
        elif hasattr(source_factory, 'get_source_instance'):
            pytdx_source = source_factory.get_source_instance('pytdx', region='a_stock')
        if pytdx_source is None and hasattr(source_factory, 'ensure_source_ready'):
            pytdx_source = await source_factory.ensure_source_ready('pytdx', region='a_stock')
        if pytdx_source is None:
            result['warnings'].append('pytdx source unavailable')
            return result
        try:
            instruments = await pytdx_source.get_instrument_list(exchange)
            pytdx_ids = {inst.get('instrument_id') for inst in (instruments or []) if inst.get('instrument_id')}
            missing_in_db = sorted(pytdx_ids - active_ids)
            missing_in_pytdx = sorted(active_ids - pytdx_ids)
            result.update({
                'status': 'success', 'count': len(pytdx_ids),
                'missing_in_db_count': len(missing_in_db), 'missing_in_pytdx_count': len(missing_in_pytdx),
                'missing_in_db_samples': missing_in_db[:20], 'missing_in_pytdx_samples': missing_in_pytdx[:20],
            })
            if missing_in_db or missing_in_pytdx:
                result['status'] = 'warning'
                result['warnings'].append('pytdx current-list differs from authoritative master data')
        except Exception as exc:
            result['status'] = 'error'
            result['errors'].append(str(exc))
        return result

    @staticmethod
    def _normalize_cninfo_title(title: Optional[str]) -> str:
        """Normalize CNInfo highlighted titles before keyword classification."""
        return str(title or "").replace("<em>", "").replace("</em>", "").replace("&nbsp;", " ").strip()

    @classmethod
    def _classify_bse_delisting_title(cls, title: Optional[str]) -> str:
        """Classify BSE delisting announcement titles for master-data mutation."""
        text = cls._normalize_cninfo_title(title)
        if not text or any(k in text for k in ("收购", "交易进展", "公开摘牌方式")):
            return "irrelevant"
        if ("摘牌" in text and ("股票" in text or "终止上市" in text)) or "终止上市暨摘牌" in text or "退市整理期届满" in text:
            return "confirmed_delisted"
        if any(k in text for k in ("拟终止", "可能被终止上市", "退市风险", "风险提示", "事先告知书")):
            return "risk_only"
        if "终止上市决定" in text or "将被终止上市" in text:
            return "decision_pending_effective_date"
        return "irrelevant"

    @staticmethod
    def _announcement_local_date(value: Optional[str]) -> Optional[date]:
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if parsed.tzinfo is not None:
                parsed = parsed.astimezone(timezone(timedelta(hours=8))).replace(tzinfo=None)
            return parsed.date()
        except Exception:
            return None

    async def _load_a_share_terminal_announcements(self, exchange: str, targets: Any) -> Any:
        """Read bounded official attachments through the existing acquisition service."""
        from instrument_master_delisting import scan_terminal_announcements

        builder = self.hooks.get("_build_official_announcement_acquisition_service")
        service = (
            builder(request_timeout_seconds=20.0, request_interval_seconds=0.2)
            if callable(builder)
            else build_official_announcement_acquisition_service(
                self.research_config, request_timeout_seconds=20.0, request_interval_seconds=0.2,
            )
        )
        config = self._hook("_get_instrument_master_sync_config", self._get_instrument_master_sync_config)()
        options: Dict[str, Any] = (
            {'scan_days': int(config.get('bse_delisting_scan_days', 730)),
             'max_pages': max(1, int(config.get('bse_delisting_scan_max_pages', 30)))}
            if exchange == 'BSE' else {}
        )
        return await asyncio.to_thread(scan_terminal_announcements, service, exchange, targets, **options)

    async def sync_instrument_master(
        self,
        exchanges: Optional[List[str]] = None,
        *,
        include_pytdx_validation: Optional[bool] = None,
        timeout_sec: Optional[int] = None,
        freshness_threshold_hours: Optional[int] = None,
        enrich_from_backup_sources: bool = True,
        audit_only: bool = False,
    ) -> Dict[str, Any]:
        """Refresh A-share stock master data and return structured diagnostics."""
        config = self._hook("_get_instrument_master_sync_config", self._get_instrument_master_sync_config)()
        a_share = list(config_manager.get_exchange_rules().a_share_exchanges)
        sync_exchanges = [ex for ex in (exchanges or config.get('exchanges') or a_share) if ex in a_share]
        include_pytdx = config.get('pytdx_validation_enabled', True) if include_pytdx_validation is None else include_pytdx_validation
        effective_timeout = timeout_sec if timeout_sec is not None else config.get('timeout_sec')
        freshness_hours = freshness_threshold_hours if freshness_threshold_hours is not None else config.get('freshness_threshold_hours')

        started_at = get_shanghai_time()
        result: Dict[str, Any] = {
            'status': 'success', 'started_at': started_at.isoformat(), 'finished_at': None, 'elapsed_sec': 0.0,
            'source_priority': ['exchange_official', 'baostock', 'akshare', 'pytdx_validation_only'],
            'exchanges': {},
            'summary': {
                'exchanges': sync_exchanges, 'added_instruments': 0, 'deactivated_instruments': 0,
                'bse_delisting_confirmed': 0, 'metadata_rows_saved': 0, 'discrepancy_rows_saved': 0,
                'active_count': 0, 'source_authority': {},
            },
            'warnings': [], 'errors': [],
        }

        source_factory = await self._ensure_source_factory()
        get_snapshot = self._hook("_get_instrument_master_snapshot", self._get_instrument_master_snapshot)
        load_terminal = self._hook("_load_a_share_terminal_announcements", self._load_a_share_terminal_announcements)
        validate_pytdx = self._hook("_validate_instrument_master_with_pytdx", self._validate_instrument_master_with_pytdx)

        for exchange in sync_exchanges:
            exchange_result: Dict[str, Any] = {
                'status': 'success', 'before': {}, 'after': {}, 'fetched_count': 0,
                'source_usage': {}, 'source_authority': None, 'source_diagnostics': {},
                'metadata_rows_saved': 0, 'discrepancy_rows_saved': 0,
                'added_count': 0, 'deactivated_count': 0, 'added_samples': [],
                'deactivated_samples': [], 'freshness': {}, 'pytdx_validation': None,
                'warnings': [], 'errors': [],
            }
            try:
                before = await get_snapshot(exchange)
                fetch_options = {"persist": False} if audit_only else {}
                fetch_coro = source_factory.get_instrument_list(
                    exchange, force_refresh=True, instrument_types=['stock'],
                    enrich_from_backup_sources=enrich_from_backup_sources, **fetch_options,
                )
                instruments = await (asyncio.wait_for(fetch_coro, timeout=effective_timeout) if effective_timeout else fetch_coro)
                source_diagnostics = (
                    source_factory.get_last_instrument_list_diagnostics(exchange, ['stock'])
                    if hasattr(source_factory, 'get_last_instrument_list_diagnostics') else {}
                )
                source_authority = (
                    source_diagnostics.get('selected_source_authority') if isinstance(source_diagnostics, dict) else None
                ) or self._infer_stock_source_authority(instruments)

                from instrument_master_delisting import AShareDelistingReconciler
                delisting_reconciliation = await AShareDelistingReconciler(
                    self.db_ops, source_factory, load_terminal,
                ).reconcile(
                    exchange, before, instruments or [], source_diagnostics,
                    audit_only=audit_only, freshness_hours=freshness_hours or 48,
                    enabled=exchange != 'BSE' or bool(config.get('bse_delisting_check_enabled', True)),
                )
                bse_delisting = None
                official_absent_delisting = None
                after = await get_snapshot(exchange)

                if exchange == 'BSE':
                    current_ids = {row.get('instrument_id') for row in instruments or []}
                    missing = before['active_ids'] - current_ids
                    remaining = sorted(missing & after['active_ids'])
                    newly_inactive = before['active_ids'] - after['active_ids']
                    bse_delisting = {
                        **delisting_reconciliation,
                        'enabled': bool(config.get('bse_delisting_check_enabled', True)),
                        'candidate_count': len(missing),
                        'confirmed_count': delisting_reconciliation['deactivated_count'],
                        'risk_only_count': delisting_reconciliation.get('risk_only_count', 0),
                        'updated_samples': [row for row in delisting_reconciliation['samples'] if row['instrument_id'] in newly_inactive],
                        'unconfirmed_count': len(remaining), 'unconfirmed_samples': remaining[:20],
                    }

                added_ids = sorted(after['all_ids'] - before['all_ids'])
                deactivated_ids = sorted(before['active_ids'] - after['active_ids'])
                source_usage = self._summarize_instrument_source_usage(instruments)
                metadata_rows_saved = 0
                discrepancy_rows_saved = 0
                metadata_saver = getattr(
                    _resolve_narrow_repo(self.db_ops, "instrument_repo", self._explicit_instrument_repo),
                    'save_instrument_master_metadata_batch',
                    None,
                )
                if instruments and callable(metadata_saver) and not audit_only:
                    maybe_saved = metadata_saver(self._build_a_share_stock_metadata_rows(instruments, source_diagnostics=source_diagnostics))
                    if inspect.isawaitable(maybe_saved):
                        metadata_rows_saved = await maybe_saved
                    else:
                        try:
                            metadata_rows_saved = int(maybe_saved or 0)
                        except (TypeError, ValueError):
                            metadata_rows_saved = 0

                discrepancy_rows = self._build_a_share_stock_discrepancy_rows(
                    exchange=exchange, before=before, instruments=instruments or [], source_diagnostics=source_diagnostics,
                )
                discrepancy_saver = getattr(
                    _resolve_narrow_repo(self.db_ops, "instrument_repo", self._explicit_instrument_repo),
                    'save_instrument_master_discrepancies',
                    None,
                )
                if discrepancy_rows and callable(discrepancy_saver):
                    maybe_saved = discrepancy_saver(discrepancy_rows, exchange=exchange, run_id=f"a_share_stock_master:{started_at.isoformat()}")
                    if inspect.isawaitable(maybe_saved):
                        discrepancy_rows_saved = await maybe_saved
                    else:
                        try:
                            discrepancy_rows_saved = int(maybe_saved or 0)
                        except (TypeError, ValueError):
                            discrepancy_rows_saved = 0

                exchange_result.update({
                    'before': {
                        'total_count': before['total_count'], 'active_count': before['active_count'],
                        'inactive_count': before['inactive_count'], 'status_counts': before['status_counts'],
                    },
                    'after': {
                        'total_count': after['total_count'], 'active_count': after['active_count'],
                        'inactive_count': after['inactive_count'], 'status_counts': after['status_counts'],
                        'source_counts': after['source_counts'],
                    },
                    'fetched_count': len(instruments or []), 'source_usage': source_usage,
                    'source_authority': source_authority, 'source_diagnostics': source_diagnostics,
                    'metadata_rows_saved': metadata_rows_saved, 'discrepancy_rows_saved': discrepancy_rows_saved,
                    'added_count': len(added_ids), 'deactivated_count': len(deactivated_ids),
                    'added_samples': added_ids[:20], 'deactivated_samples': deactivated_ids[:20],
                    'freshness': after['freshness'], 'bse_delisting': bse_delisting,
                    'official_absent_delisting': official_absent_delisting,
                    'delisting_reconciliation': delisting_reconciliation, 'audit_only': audit_only,
                })

                if delisting_reconciliation:
                    exchange_result['warnings'].extend(delisting_reconciliation['warnings'])
                    exchange_result['errors'].extend(delisting_reconciliation['errors'])
                    if delisting_reconciliation['status'] != 'success':
                        exchange_result['status'] = delisting_reconciliation['status']
                if not instruments:
                    exchange_result['status'] = 'warning'
                    exchange_result['warnings'].append('empty instrument list from primary route')
                if source_authority in {'baostock_fallback', 'akshare_fallback', 'degraded'}:
                    exchange_result['warnings'].append(f"official exchange source did not provide authoritative rows; source_authority={source_authority}")
                    exchange_result['status'] = 'warning'

                if include_pytdx:
                    pytdx_result = await validate_pytdx(exchange, after['active_ids'])
                    exchange_result['pytdx_validation'] = pytdx_result
                    if pytdx_result.get('status') in ('warning', 'error'):
                        exchange_result['warnings'].extend(pytdx_result.get('warnings', []))
                        exchange_result['errors'].extend(pytdx_result.get('errors', []))
                        if exchange_result['status'] == 'success':
                            exchange_result['status'] = pytdx_result['status']

                if freshness_hours and after['freshness'].get('latest_updated_at'):
                    try:
                        latest = datetime.fromisoformat(str(after['freshness']['latest_updated_at']).replace('Z', '+00:00'))
                        if latest.tzinfo is not None:
                            latest = latest.replace(tzinfo=None)
                        age_hours = (datetime.now() - latest).total_seconds() / 3600
                        exchange_result['freshness']['age_hours'] = round(age_hours, 2)
                        if age_hours > float(freshness_hours):
                            exchange_result['warnings'].append(f"master data freshness exceeds {freshness_hours}h")
                            if exchange_result['status'] == 'success':
                                exchange_result['status'] = 'warning'
                    except Exception:
                        exchange_result['warnings'].append('unable to parse master data freshness timestamp')
                        if exchange_result['status'] == 'success':
                            exchange_result['status'] = 'warning'

                result['summary']['added_instruments'] += exchange_result['added_count']
                result['summary']['deactivated_instruments'] += exchange_result['deactivated_count']
                if bse_delisting:
                    result['summary']['bse_delisting_confirmed'] += int(bse_delisting.get('confirmed_count', 0) or 0)
                    if bse_delisting.get('warnings'):
                        exchange_result['warnings'].extend(bse_delisting['warnings'])
                        if exchange_result['status'] == 'success':
                            exchange_result['status'] = 'warning'
                    if bse_delisting.get('errors'):
                        exchange_result['errors'].extend(bse_delisting['errors'])
                        exchange_result['status'] = 'error'
                result['summary']['active_count'] += exchange_result['after'].get('active_count', 0)
                result['summary']['metadata_rows_saved'] += metadata_rows_saved
                result['summary']['discrepancy_rows_saved'] += discrepancy_rows_saved
                if source_authority:
                    authority_counts = result['summary'].setdefault('source_authority', {})
                    authority_counts[source_authority] = authority_counts.get(source_authority, 0) + 1

            except asyncio.TimeoutError:
                exchange_result['status'] = 'error'
                exchange_result['errors'].append(f'instrument master sync timed out after {effective_timeout}s')
            except Exception as exc:
                exchange_result['status'] = 'error'
                exchange_result['errors'].append(str(exc))

            if exchange_result['warnings']:
                result['warnings'].extend([f"{exchange}: {w}" for w in exchange_result['warnings']])
            if exchange_result['errors']:
                result['errors'].extend([f"{exchange}: {e}" for e in exchange_result['errors']])
            result['exchanges'][exchange] = exchange_result

        if result['errors']:
            result['status'] = 'error'
        elif result['warnings']:
            result['status'] = 'warning'
        finished_at = get_shanghai_time()
        result['finished_at'] = finished_at.isoformat()
        result['elapsed_sec'] = round((finished_at - started_at).total_seconds(), 3)
        return result

    @staticmethod
    def _date_text(value: Any) -> Optional[str]:
        return date_text(value)

    @staticmethod
    def _date_from_any(value: Any) -> Optional[date]:
        return date_from_any(value)

    @staticmethod
    def _bounded_samples(items: List[Dict[str, Any]], limit: int = 10) -> List[Dict[str, Any]]:
        return DelistedQuoteBackfillService._bounded_samples(items, limit)

    async def get_delisted_a_share_quote_backfill_coverage(
        self, *, exchanges: Optional[List[str]] = None, delisted_year_start: Optional[int] = None,
        delisted_year_end: Optional[int] = None, instrument_ids: Optional[List[str]] = None,
        include_already_covered: bool = False, limit: Optional[int] = None, sample_limit: int = 10,
    ) -> Dict[str, Any]:
        """Delegate delisted A-share quote backfill coverage inspection."""
        return await self._get_delisted_backfill_service().get_delisted_a_share_quote_backfill_coverage(
            exchanges=exchanges, delisted_year_start=delisted_year_start, delisted_year_end=delisted_year_end,
            instrument_ids=instrument_ids, include_already_covered=include_already_covered,
            limit=limit, sample_limit=sample_limit,
        )

    async def run_delisted_a_share_quote_backfill(
        self, *, exchanges: Optional[List[str]] = None, delisted_year_start: Optional[int] = None,
        delisted_year_end: Optional[int] = None, delisted_start_date: Optional[Union[str, date, datetime]] = None,
        delisted_end_date: Optional[Union[str, date, datetime]] = None, instrument_ids: Optional[List[str]] = None,
        include_already_covered: bool = False, limit: Optional[int] = None, dry_run: bool = True,
        per_instrument_timeout_sec: Optional[int] = None, fail_fast: bool = False,
        sample_limit: int = 10, progress_log_every: int = 25,
    ) -> Dict[str, Any]:
        """Delegate delisted A-share historical quote backfill."""
        return await self._get_delisted_backfill_service().run_delisted_a_share_quote_backfill(
            exchanges=exchanges, delisted_year_start=delisted_year_start, delisted_year_end=delisted_year_end,
            delisted_start_date=delisted_start_date, delisted_end_date=delisted_end_date,
            instrument_ids=instrument_ids, include_already_covered=include_already_covered, limit=limit,
            dry_run=dry_run, per_instrument_timeout_sec=per_instrument_timeout_sec, fail_fast=fail_fast,
            sample_limit=sample_limit, progress_log_every=progress_log_every,
        )

    async def _maybe_sync_instrument_master_before_daily_update(
        self,
        exchanges: List[str],
        target_date: date,
        instrument_types: Optional[List[str]] = None,
        job_name: str = 'daily_data_update',
    ) -> Dict[str, Any]:
        """Compatibility wrapper for daily update master governance."""
        config = self._hook("_get_instrument_master_sync_config", self._get_instrument_master_sync_config)()
        force_refresh_job_names = self._hook("_get_instrument_master_force_refresh_job_names", self._get_instrument_master_force_refresh_job_names)()
        if not config.get('enabled', True) or not config.get('run_before_daily_update', True):
            return {'status': 'skipped', 'reason': 'disabled_by_config', 'exchanges': {}, 'warnings': [], 'errors': []}
        local_today = get_shanghai_time().date()
        force_refresh = 'daily_data_update' in force_refresh_job_names and target_date >= local_today - timedelta(days=1)
        result = await self._hook("run_master_governance_for_job", self.run_master_governance_for_job)(
            job_name=job_name, exchanges=exchanges, instrument_types=instrument_types or ['stock', 'index'],
            job_type='current', target_date=target_date, force_refresh=force_refresh,
            include_pytdx_validation=config.get('pytdx_validation_enabled', True),
            continue_on_failure=config.get('continue_on_failure', True),
        )
        if result.get('reason') == 'historical_current_master_governance_skipped':
            result['reason'] = 'historical_backfill_current_master_sync_skipped'
        return result

    async def _resolve_a_share_previous_trading_day(self, exchange: str, target_date: date) -> Optional[date]:
        """Load the official previous trading day for A-share daily catch-up."""
        getter = getattr(
            _resolve_narrow_repo(self.db_ops, "calendar_repo", self._explicit_calendar_repo),
            'get_previous_trading_day',
            None,
        )
        if not inspect.iscoroutinefunction(getter):
            return None
        try:
            previous_trading_day = self._hook("_coerce_date", coerce_date)(await getter(exchange, target_date))
        except Exception as exc:
            im_logger.warning("[InstrumentMasterService] Failed to load previous trading day for %s %s: %s", exchange, target_date, exc)
            return None
        if previous_trading_day is None:
            im_logger.warning("[InstrumentMasterService] Previous trading day unknown for %s %s; skip short-gap catch-up", exchange, target_date)
        return previous_trading_day

    async def _ensure_research_job_instrument_master_governance(
        self, *, exchanges: Optional[List[str]], job_name: str, job_type: str = 'current',
    ) -> Dict[str, Any]:
        """Run shared master governance before research jobs resolve universes."""
        force_refresh_job_names = self._hook("_get_instrument_master_force_refresh_job_names", self._get_instrument_master_force_refresh_job_names)()
        return await self._hook("run_master_governance_for_job", self.run_master_governance_for_job)(
            job_name=job_name, exchanges=exchanges, instrument_types=['stock'],
            job_type=job_type, force_refresh=job_name in force_refresh_job_names,
        )

    def _attach_instrument_master_governance(self, result: Dict[str, Any], governance: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        """Attach governance diagnostics without changing domain-specific fields."""
        if isinstance(result, dict) and governance is not None:
            result['instrument_master_governance'] = governance
        return result


__all__ = ["InstrumentMasterService"]
