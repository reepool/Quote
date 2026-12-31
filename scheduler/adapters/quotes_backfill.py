"""Domain adapter mixin for A-share historical quote/calendar/dividend backfill."""

from __future__ import annotations

import hashlib
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

from research.backtest_data.corporate_action_projection import (
    CanonicalCorporateActionProjector,
)
from research.backtest_data.index_constituent_history_backfill import SUPPORTED_INDEXES
from scheduler.adapters.base import (
    _ca_task_target,
    _domain_task_target,
    get_backtest_data_maintenance,
    get_backtest_rollout_policy,
    get_config_manager,
    get_data_manager,
    get_quote_database_path,
    get_scheduler_logger,
)
from scheduler.adapters.quotes_stages import (
    get_run_backtest_stage,
    get_run_index_constituent_history_stage,
)
from scheduler.job_config import JobConfig
from scheduler.report_formatters_market import (
    _attach_instrument_master_governance_report,
    _format_a_share_historical_backfill_report,
)
from scheduler.report_formatters_research import _financial_vintage_stage_report
from utils.a_share_historical_backfill import (
    A_SHARE_BACKFILL_DEFAULT_SCOPES,
    A_SHARE_BACKFILL_OPTIONAL_SCOPES,
    A_SHARE_EXCHANGE_INCEPTION,
    AShareBackfillCheckpointStore,
    coerce_date,
    evaluate_calendar_coverage,
    normalize_a_share_backfill_parameters,
    normalize_string_list,
    serialize_checkpoint_parameters,
)


class QuoteBackfillAdapterMixin:
    """Thin scheduler adapter for A-share historical backfill orchestration."""


    async def a_share_daily_data_historical_backfill(
        self,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        scopes: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        dry_run: bool = True,
        scan_sources: bool = False,
        resume: bool = True,
        checkpoint_id: Optional[str] = None,
        chunk_size: int = 100,
        repair_universe_mode: str = 'historical_backfill',
        override_lifecycle_filter: bool = False,
        repair_universe_limit: Optional[int] = None,
        force_current_master_refresh: bool = True,
        repair_pending_factor_quotes: bool = False,
        index_instrument_ids: Optional[List[str]] = None,
        index_daily_request_reserve: int = 5000,
        index_sampling: str = 'daily',
        index_max_queries_per_run: int = 4000,
        index_checkpoint_path: Optional[str] = None,
        per_instrument_timeout_sec: Optional[int] = 30,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Run the dry-run-first governed A-share historical backfill pipeline."""
        task_id = 'a_share_daily_data_historical_backfill'
        self._active_tasks.add(task_id)
        result: Dict[str, Any] = {}
        try:
            parameters = normalize_a_share_backfill_parameters(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                scopes=scopes,
                instrument_ids=instrument_ids,
                dry_run=dry_run,
                scan_sources=scan_sources,
                resume=resume,
                chunk_size=chunk_size,
                repair_universe_mode=repair_universe_mode,
                override_lifecycle_filter=override_lifecycle_filter,
                force_current_master_refresh=force_current_master_refresh,
                repair_pending_factor_quotes=repair_pending_factor_quotes,
            )
            if repair_universe_limit is not None:
                repair_universe_limit = int(repair_universe_limit)
                if repair_universe_limit < 1:
                    raise ValueError('repair_universe_limit must be positive')
            if per_instrument_timeout_sec is not None:
                per_instrument_timeout_sec = int(per_instrument_timeout_sec)
                if per_instrument_timeout_sec < 1:
                    raise ValueError('per_instrument_timeout_sec must be positive')
            normalized_index_ids = [
                item.upper() for item in normalize_string_list(index_instrument_ids)
            ] or list(SUPPORTED_INDEXES)
            index_daily_request_reserve = int(index_daily_request_reserve)
            if index_daily_request_reserve < 0:
                raise ValueError('index_daily_request_reserve must not be negative')
            index_sampling = str(index_sampling or 'daily').strip().lower()
            if index_sampling not in {'daily', 'monthly'}:
                raise ValueError('index_sampling must be daily or monthly')
            index_max_queries_per_run = int(index_max_queries_per_run)
            if index_max_queries_per_run < 1 or index_max_queries_per_run > 4500:
                raise ValueError('index_max_queries_per_run must be between 1 and 4500')

            checkpoint_parameters = dict(parameters)
            checkpoint_parameters.update({
                'repair_universe_limit': repair_universe_limit,
                'per_instrument_timeout_sec': per_instrument_timeout_sec,
            })
            if 'index_composition' in parameters['scopes']:
                checkpoint_parameters.update({
                    'index_instrument_ids': normalized_index_ids,
                    'index_daily_request_reserve': index_daily_request_reserve,
                    'index_sampling': index_sampling,
                    'index_max_queries_per_run': index_max_queries_per_run,
                })
            data_dir = get_data_manager().data_config.get('data_dir', 'data')
            checkpoint_store = AShareBackfillCheckpointStore(data_dir)
            resolved_checkpoint_id = checkpoint_store.resolve_id(
                checkpoint_parameters,
                checkpoint_id,
                prefer_existing=parameters['resume'] and not parameters['dry_run'],
            )
            checkpoint = None
            if parameters['resume'] and not parameters['dry_run']:
                checkpoint = checkpoint_store.load(
                    resolved_checkpoint_id,
                    checkpoint_parameters,
                )

            result = {
                'status': (
                    'scan_only'
                    if parameters['scan_sources']
                    else ('dry_run' if parameters['dry_run'] else 'success')
                ),
                'operation': task_id,
                'dry_run': parameters['dry_run'],
                'scan_sources': parameters['scan_sources'],
                'checkpoint_id': resolved_checkpoint_id,
                'checkpoint_path': str(checkpoint_store.path_for(resolved_checkpoint_id)),
                'resumed': bool(checkpoint),
                'parameters': serialize_checkpoint_parameters(checkpoint_parameters),
                'stages': {},
                'blockers': [],
                'warnings': [],
                'errors': [],
                'failure_samples': [],
            }
            selected_optional_scopes = sorted(
                set(parameters['scopes']) & set(A_SHARE_BACKFILL_OPTIONAL_SCOPES)
            )
            for optional_scope in selected_optional_scopes:
                if optional_scope == 'index_composition':
                    continue
                result['stages'][optional_scope] = {
                    'status': 'unavailable',
                    'reuse_decision': 'extend_existing',
                    'inherited_scope': {
                        'start_date': parameters['start_date'].isoformat(),
                        'end_date': parameters['end_date'].isoformat(),
                        'exchanges': list(parameters['exchanges']),
                        'instrument_ids': list(parameters['instrument_ids']),
                    },
                    'provider_usage': [],
                    'network_requests': 0,
                    'inserted': 0,
                    'changed': 0,
                    'unchanged': 0,
                    'watermark': None,
                    'blockers': ['historical_source_not_proven_by_bounded_probe'],
                }
            if 'index_composition' in selected_optional_scopes:
                resolved_index_checkpoint_path = index_checkpoint_path or str(
                    Path(data_dir)
                    / 'backfill_checkpoints'
                    / f"{resolved_checkpoint_id}_index_composition.json"
                )
                index_stage = await get_run_index_constituent_history_stage(
                    start_date=parameters['start_date'],
                    end_date=parameters['end_date'],
                    index_instrument_ids=normalized_index_ids,
                    daily_request_reserve=index_daily_request_reserve,
                    sampling=index_sampling,
                    max_queries_per_run=index_max_queries_per_run,
                    checkpoint_path=resolved_index_checkpoint_path,
                    dry_run=parameters['dry_run'],
                    resume=parameters['resume'],
                )
                result['stages']['index_composition'] = index_stage
                if index_stage.get('status') in {
                    'partial', 'blocked', 'unavailable', 'failed'
                }:
                    result['blockers'].extend(
                        f"index_composition:{item}"
                        for item in (index_stage.get('blockers') or [])
                    )
                result['failure_samples'].extend(
                    {
                        'instrument_id': item.get('unit_id', 'index_composition'),
                        'reason': item.get('reason', 'failed'),
                    }
                    for item in (index_stage.get('failures') or [])[:10]
                    if isinstance(item, dict)
                )
            selected_default_scopes = (
                set(parameters['scopes']) & set(A_SHARE_BACKFILL_DEFAULT_SCOPES)
            )
            if selected_optional_scopes and not selected_default_scopes:
                stage_statuses = [
                    str((result['stages'].get(scope) or {}).get('status') or 'unavailable')
                    for scope in selected_optional_scopes
                ]
                if len(stage_statuses) == 1:
                    result['status'] = stage_statuses[0]
                elif any(status in {'blocked', 'failed', 'error'} for status in stage_statuses):
                    result['status'] = 'blocked'
                elif any(status in {'success', 'dry_run'} for status in stage_statuses):
                    result['status'] = 'partial'
                else:
                    result['status'] = 'unavailable'
                if self.telegram_enabled:
                    await self._send_task_report(
                        report_data={
                            'name': 'A 股历史全量回补',
                            'status': result['status'],
                            'content': _format_a_share_historical_backfill_report(result),
                            'result': result,
                        },
                        report_type='maintenance_report',
                        task_name=task_id,
                        job_config=job_config,
                    )
                return result

            # Stage 1: optional current-master refresh. A resumed checkpoint
            # already owns a frozen universe and must not silently replace it.
            if checkpoint and checkpoint.get('universe'):
                master_stage = {
                    'status': 'skipped',
                    'reason': 'resume_uses_frozen_universe',
                }
            elif 'master' not in parameters['scopes']:
                master_stage = {'status': 'skipped', 'reason': 'scope_not_selected'}
            elif parameters['dry_run']:
                master_stage = {
                    'status': 'dry_run',
                    'reason': 'current_master_refresh_planned',
                }
            elif parameters['force_current_master_refresh']:
                master_stage = await get_data_manager()._run_repair_current_master_refresh(
                    job_name=task_id,
                    exchanges=parameters['exchanges'],
                    instrument_types=['stock'],
                    target_date=parameters['end_date'],
                    scopes=['a_share_stock'],
                )
                if str(master_stage.get('status') or '').lower() in {
                    'failed', 'error', 'blocked'
                }:
                    result['blockers'].append('master_governance_failed')
            else:
                master_stage = {
                    'status': 'skipped',
                    'reason': 'current_master_refresh_disabled',
                }
            result['stages']['master'] = master_stage
            master_blocked = 'master_governance_failed' in result['blockers']

            if checkpoint and checkpoint.get('universe'):
                frozen_universe = list(checkpoint.get('universe') or [])
                universe_diagnostics = dict(
                    checkpoint.get('universe_diagnostics') or {}
                )
                candidate_universe_ids = list(
                    checkpoint.get('candidate_universe_ids')
                    or [item.get('instrument_id') for item in frozen_universe]
                )
            else:
                frozen_universe = []
                universe_diagnostics = {}
                candidate_universe_ids = []
                requested_ids = set(parameters['instrument_ids'])
                for exchange in parameters['exchanges']:
                    raw_instruments = await get_data_manager().db_ops.get_repair_universe_instruments(
                        exchange,
                        instrument_types=['stock'],
                    )
                    selected_candidates = [
                        item for item in raw_instruments
                        if not requested_ids
                        or item.get('instrument_id') in requested_ids
                    ]
                    if repair_universe_limit is not None:
                        selected_candidates = selected_candidates[:repair_universe_limit]
                    candidate_universe_ids.extend(
                        item.get('instrument_id')
                        for item in selected_candidates
                        if item.get('instrument_id')
                    )
                    governed, diagnostics = await get_data_manager().filter_repair_universe(
                        raw_instruments,
                        start_date=parameters['start_date'],
                        end_date=parameters['end_date'],
                        mode=parameters['repair_universe_mode'],
                        instrument_ids=parameters['instrument_ids'],
                        override_lifecycle_filter=parameters['override_lifecycle_filter'],
                        limit=repair_universe_limit,
                    )
                    universe_diagnostics[exchange] = diagnostics
                    for instrument in governed:
                        frozen_universe.append({
                            'instrument_id': instrument['instrument_id'],
                            'symbol': instrument['symbol'],
                            'exchange': exchange,
                            'start_date': (
                                _domain_task_target("instrument_master_service", "_date_from_any")(
                                    instrument.get('_repair_start_date')
                                ) or parameters['start_date']
                            ).isoformat(),
                            'end_date': (
                                _domain_task_target("instrument_master_service", "_date_from_any")(
                                    instrument.get('_repair_end_date')
                                ) or parameters['end_date']
                            ).isoformat(),
                        })
                result['universe_diagnostics'] = universe_diagnostics

            result['universe_diagnostics'] = universe_diagnostics

            lifecycle_reason_distribution: Dict[str, int] = {}
            lifecycle_samples: List[Dict[str, Any]] = []
            lifecycle_skipped = 0
            degraded_fallbacks = 0
            for diagnostics in universe_diagnostics.values():
                lifecycle_skipped += int(
                    diagnostics.get('skipped_instrument_count', 0) or 0
                )
                degraded_fallbacks += int(
                    diagnostics.get('degraded_fallback_count', 0) or 0
                )
                for reason, count in (
                    diagnostics.get('reason_distribution') or {}
                ).items():
                    lifecycle_reason_distribution[reason] = (
                        lifecycle_reason_distribution.get(reason, 0)
                        + int(count or 0)
                    )
                lifecycle_samples.extend(
                    item
                    for item in (diagnostics.get('samples') or [])
                    if item.get('reason') == 'inactive_without_lifecycle_boundary'
                )
                lifecycle_samples.extend(
                    diagnostics.get('degraded_fallback_samples') or []
                )
            unresolved_lifecycle = int(
                lifecycle_reason_distribution.get(
                    'inactive_without_lifecycle_boundary', 0
                ) or 0
            )
            result['lifecycle_completeness'] = {
                'status': (
                    'partial'
                    if unresolved_lifecycle or degraded_fallbacks
                    else 'success'
                ),
                'totals': {
                    'candidate_instruments': len(set(candidate_universe_ids)),
                    'eligible_instruments': len(frozen_universe),
                    'skipped_instruments': lifecycle_skipped,
                    'unresolved_lifecycle_instruments': unresolved_lifecycle,
                    'degraded_lifecycle_fallbacks': degraded_fallbacks,
                },
                'reason_distribution': lifecycle_reason_distribution,
                'samples': lifecycle_samples[:20],
            }

            result['universe'] = {
                'instrument_count': len(frozen_universe),
                'by_exchange': {
                    exchange: sum(
                        1 for item in frozen_universe if item.get('exchange') == exchange
                    )
                    for exchange in parameters['exchanges']
                },
            }
            if not frozen_universe:
                result['blockers'].append('historical_repair_universe_empty')
            universe_blocked = not frozen_universe

            if checkpoint is None:
                checkpoint = checkpoint_store.initialize(
                    resolved_checkpoint_id,
                    checkpoint_parameters,
                    frozen_universe,
                )
            checkpoint['universe_diagnostics'] = universe_diagnostics
            checkpoint['candidate_universe_ids'] = sorted(set(candidate_universe_ids))
            checkpoint.setdefault('stages', {})['master'] = master_stage
            if not parameters['dry_run']:
                checkpoint_store.save(checkpoint)

            def completed_chunks(stage_name: str) -> set[str]:
                stage_state = checkpoint.setdefault('stages', {}).setdefault(stage_name, {})
                return set(stage_state.get('completed_chunks') or [])

            def mark_chunk_complete(stage_name: str, chunk_id_value: str) -> None:
                stage_state = checkpoint.setdefault('stages', {}).setdefault(stage_name, {})
                completed = set(stage_state.get('completed_chunks') or [])
                completed.add(chunk_id_value)
                stage_state['completed_chunks'] = sorted(completed)
                if not parameters['dry_run']:
                    checkpoint_store.save(checkpoint)

            def iter_chunks() -> List[tuple[str, str, List[Dict[str, Any]]]]:
                chunks = []
                for exchange in parameters['exchanges']:
                    exchange_items = [
                        item for item in frozen_universe
                        if item.get('exchange') == exchange
                    ]
                    for offset in range(0, len(exchange_items), parameters['chunk_size']):
                        chunk = exchange_items[offset: offset + parameters['chunk_size']]
                        identity = hashlib.sha1(
                            ','.join(item['instrument_id'] for item in chunk).encode('utf-8')
                        ).hexdigest()[:12]
                        chunks.append((exchange, f"{exchange}:{offset // parameters['chunk_size']}:{identity}", chunk))
                return chunks

            chunks = iter_chunks()

            # Stage 2: refresh when selected, always validate when quotes need it.
            blocked_exchanges = set()
            calendar_items = {}
            calendar_required = 'calendar' in parameters['scopes'] or 'quotes' in parameters['scopes']
            if calendar_required:
                for exchange in parameters['exchanges']:
                    effective_start = max(
                        parameters['start_date'],
                        A_SHARE_EXCHANGE_INCEPTION[exchange],
                    )
                    update_error = None
                    updated_rows = 0
                    if 'calendar' in parameters['scopes'] and not parameters['dry_run']:
                        try:
                            updated_rows = await get_data_manager()._update_trading_calendar(
                                exchange,
                                effective_start,
                                parameters['end_date'],
                            )
                        except Exception as exc:
                            update_error = str(exc)
                    records = await get_data_manager().db_ops.get_trading_calendar_records(
                        exchange,
                        effective_start,
                        parameters['end_date'],
                    )
                    coverage = evaluate_calendar_coverage(
                        exchange,
                        parameters['start_date'],
                        parameters['end_date'],
                        records,
                    )
                    coverage['updated_rows'] = int(updated_rows or 0)
                    if update_error:
                        coverage['update_error'] = update_error
                        result['warnings'].append(
                            f"{exchange} calendar refresh failed: {update_error}"
                        )
                    if coverage['status'] == 'blocked':
                        blocked_exchanges.add(exchange)
                        result['blockers'].append(
                            f"{exchange}:calendar_coverage_incomplete:{coverage['missing_days']}"
                        )
                    calendar_items[exchange] = coverage
                calendar_status = 'blocked' if blocked_exchanges else (
                    'dry_run' if parameters['dry_run'] else 'success'
                )
                calendar_stage = {
                    'status': calendar_status,
                    'exchanges': calendar_items,
                    'counters': {
                        'exchanges': len(calendar_items),
                        'blocked_exchanges': len(blocked_exchanges),
                        'missing_days': sum(
                            int(item.get('missing_days', 0) or 0)
                            for item in calendar_items.values()
                        ),
                    },
                }
            else:
                calendar_stage = {'status': 'skipped', 'reason': 'scope_not_selected'}
            result['stages']['calendar'] = calendar_stage
            checkpoint.setdefault('stages', {})['calendar'] = calendar_stage
            if not parameters['dry_run']:
                checkpoint_store.save(checkpoint)

            # Stage 3: bounded quote chunks. Existing range-backfill defaults are
            # untouched; the new optional filters are supplied only here.
            quote_totals = {
                'chunks_total': sum(1 for exchange, _, _ in chunks if exchange not in blocked_exchanges),
                'chunks_completed': 0,
                'chunks_resumed': 0,
                'success_count': 0,
                'failure_count': 0,
                'quotes_added': 0,
            }
            if 'quotes' not in parameters['scopes']:
                quote_stage = {'status': 'skipped', 'reason': 'scope_not_selected', 'totals': quote_totals}
            elif parameters['dry_run']:
                quote_stage = {'status': 'dry_run', 'totals': quote_totals}
            elif master_blocked or universe_blocked:
                quote_stage = {
                    'status': 'blocked',
                    'reason': (
                        'master_governance_failed'
                        if master_blocked
                        else 'historical_repair_universe_empty'
                    ),
                    'totals': quote_totals,
                }
            elif blocked_exchanges:
                runnable = [item for item in chunks if item[0] not in blocked_exchanges]
                if not runnable:
                    quote_stage = {
                        'status': 'blocked',
                        'reason': 'calendar_coverage_incomplete',
                        'totals': quote_totals,
                    }
                else:
                    quote_stage = {'status': 'partial', 'totals': quote_totals}
            else:
                quote_stage = {'status': 'success', 'totals': quote_totals}

            if (
                'quotes' in parameters['scopes']
                and not parameters['dry_run']
                and not master_blocked
                and not universe_blocked
            ):
                completed = completed_chunks('quotes')
                for exchange, chunk_identity, chunk in chunks:
                    if exchange in blocked_exchanges:
                        continue
                    if chunk_identity in completed:
                        quote_totals['chunks_resumed'] += 1
                        quote_totals['chunks_completed'] += 1
                        continue
                    chunk_result = await get_data_manager().update_daily_data_range(
                        exchanges=[exchange],
                        start_date=parameters['start_date'],
                        end_date=parameters['end_date'],
                        per_instrument_timeout_sec=per_instrument_timeout_sec,
                        instrument_types=['stock'],
                        run_factor_audit=False,
                        repair_universe_mode=parameters['repair_universe_mode'],
                        override_lifecycle_filter=parameters['override_lifecycle_filter'],
                        instrument_ids=[item['instrument_id'] for item in chunk],
                        instrument_date_ranges={
                            item['instrument_id']: {
                                'start_date': item['start_date'],
                                'end_date': item['end_date'],
                            }
                            for item in chunk
                        },
                        sync_adjustment_factors='factors' in parameters['scopes'],
                        factor_sync_reason='historical_backfill',
                        force_current_master_refresh=False,
                    )
                    quote_totals['success_count'] += int(chunk_result.get('success_count', 0) or 0)
                    quote_totals['failure_count'] += int(chunk_result.get('failure_count', 0) or 0)
                    quote_totals['quotes_added'] += int(chunk_result.get('total_quotes_added', 0) or 0)
                    exchange_stats = chunk_result.get('exchange_stats') or {}
                    chunk_failed = (
                        int(chunk_result.get('failure_count', 0) or 0) > 0
                        or bool(chunk_result.get('error'))
                        or any(
                            isinstance(item, dict) and bool(item.get('error'))
                            for item in exchange_stats.values()
                        )
                    )
                    if not chunk_failed:
                        mark_chunk_complete('quotes', chunk_identity)
                        quote_totals['chunks_completed'] += 1
                    else:
                        quote_stage['status'] = 'partial'
                        result['failure_samples'].append({
                            'exchange': exchange,
                            'reason': 'quote_chunk_failed',
                            'chunk_id': chunk_identity,
                        })
            result['stages']['quotes'] = quote_stage

            # Stages 4/5 share one TDX request pass. Raw events are saved first;
            # factor derivation updates only events with prior-close evidence.
            corporate_selected = bool({'dividends', 'factors'} & set(parameters['scopes']))
            corporate_totals = {
                'chunks_total': len(chunks),
                'chunks_completed': 0,
                'chunks_resumed': 0,
                'raw_events': 0,
                'saved_events': 0,
                'existing_events_refreshed': 0,
                'derived_factors': 0,
                'pending_factors': 0,
                'empty_instruments': 0,
                'timeouts': 0,
                'errors': 0,
            }
            corporate_status = 'skipped'
            if corporate_selected:
                corporate_status = (
                    'scan_only'
                    if parameters['scan_sources']
                    else ('dry_run' if parameters['dry_run'] else 'success')
                )
                if (
                    (not parameters['dry_run'] or parameters['scan_sources'])
                    and (master_blocked or universe_blocked)
                ):
                    corporate_status = 'blocked'
            if (
                corporate_selected
                and (not parameters['dry_run'] or parameters['scan_sources'])
                and not master_blocked
                and not universe_blocked
            ):
                completed = (
                    set()
                    if parameters['scan_sources']
                    else completed_chunks('corporate_actions')
                )
                for exchange, chunk_identity, chunk in chunks:
                    if chunk_identity in completed:
                        corporate_totals['chunks_resumed'] += 1
                        corporate_totals['chunks_completed'] += 1
                        continue
                    chunk_result = await _ca_task_target("corporate_action_observation_service", "backfill_tdx_xdxr_history")(
                        exchanges=[exchange],
                        start_date=parameters['start_date'],
                        end_date=parameters['end_date'],
                        instrument_ids=[item['instrument_id'] for item in chunk],
                        instrument_date_ranges={
                            item['instrument_id']: {
                                'start_date': item['start_date'],
                                'end_date': item['end_date'],
                            }
                            for item in chunk
                        },
                        derive_factors='factors' in parameters['scopes'],
                        repair_universe_mode=parameters['repair_universe_mode'],
                        override_lifecycle_filter=parameters['override_lifecycle_filter'],
                        per_instrument_timeout_sec=per_instrument_timeout_sec,
                        dry_run=parameters['dry_run'],
                    )
                    totals = chunk_result.get('totals') or {}
                    for key in (
                        'raw_events', 'saved_events', 'existing_events_refreshed',
                        'derived_factors', 'pending_factors', 'empty_instruments',
                        'timeouts', 'errors',
                    ):
                        corporate_totals[key] += int(totals.get(key, 0) or 0)
                    successful_chunk_statuses = (
                        {'success', 'dry_run'}
                        if parameters['scan_sources']
                        else {'success'}
                    )
                    if chunk_result.get('status') in successful_chunk_statuses:
                        if not parameters['scan_sources']:
                            mark_chunk_complete('corporate_actions', chunk_identity)
                        corporate_totals['chunks_completed'] += 1
                    else:
                        corporate_status = 'partial'
                        result['failure_samples'].extend(
                            (chunk_result.get('samples') or [])[:5]
                        )

            result['stages']['dividends'] = (
                {'status': corporate_status, 'totals': corporate_totals}
                if 'dividends' in parameters['scopes']
                else {'status': 'skipped', 'reason': 'scope_not_selected'}
            )
            result['stages']['factors'] = (
                {'status': corporate_status, 'totals': corporate_totals}
                if 'factors' in parameters['scopes']
                else {'status': 'skipped', 'reason': 'scope_not_selected'}
            )

            pending_summary: Dict[str, Any] = {
                'status': 'skipped',
                'totals': {
                    'pending_factors': 0,
                    'pending_instruments': 0,
                    'pending_cash_events': 0,
                },
                'instrument_ids': [],
                'samples': [],
            }
            pending_repair_stage: Dict[str, Any] = {
                'status': 'skipped',
                'reason': (
                    'repair_not_requested'
                    if not parameters['repair_pending_factor_quotes']
                    else 'not_applicable'
                ),
            }
            reconciliation: Dict[str, Any] = {
                'status': 'skipped',
                'totals': {},
            }
            completeness_stage: Dict[str, Any] = {
                'status': 'skipped',
                'reason': 'corporate_action_scope_not_selected',
                'totals': {},
                'reasons': [],
                'samples': [],
            }

            if corporate_selected and parameters['dry_run']:
                completeness_stage = {
                    'status': (
                        'scan_only' if parameters['scan_sources'] else 'dry_run'
                    ),
                    'totals': {
                        'pending_factors': corporate_totals['pending_factors'],
                        **result['lifecycle_completeness']['totals'],
                    },
                    'reasons': [],
                    'samples': result['lifecycle_completeness']['samples'][:20],
                }
            elif corporate_selected and (master_blocked or universe_blocked):
                completeness_stage = {
                    'status': 'blocked',
                    'reason': (
                        'master_governance_failed'
                        if master_blocked
                        else 'historical_repair_universe_empty'
                    ),
                    'totals': result['lifecycle_completeness']['totals'],
                    'reasons': ['corporate_action_completeness_not_evaluated'],
                    'samples': result['lifecycle_completeness']['samples'][:20],
                }
            elif corporate_selected:
                completeness_ids = sorted(set(candidate_universe_ids))
                pending_summary = (
                    await _ca_task_target("corporate_action_read_service", "get_tdx_xdxr_pending_factor_summary")(
                        start_date=parameters['start_date'],
                        end_date=parameters['end_date'],
                        instrument_ids=completeness_ids,
                    )
                )

                if parameters['repair_pending_factor_quotes']:
                    pending_ids = list(pending_summary.get('instrument_ids') or [])
                    if not pending_ids:
                        pending_repair_stage = {
                            'status': 'success',
                            'reason': 'no_pending_factors',
                            'totals': {
                                'target_instruments': 0,
                                'remaining_pending_factors': 0,
                            },
                        }
                    else:
                        quote_repair = await _domain_task_target("delisted_quote_backfill_service", "run_delisted_a_share_quote_backfill")(
                            exchanges=parameters['exchanges'],
                            instrument_ids=pending_ids,
                            dry_run=False,
                            per_instrument_timeout_sec=per_instrument_timeout_sec,
                        )
                        frozen_by_id = {
                            item['instrument_id']: item for item in frozen_universe
                        }
                        repair_ranges = {
                            instrument_id: {
                                'start_date': frozen_by_id[instrument_id]['start_date'],
                                'end_date': frozen_by_id[instrument_id]['end_date'],
                            }
                            for instrument_id in pending_ids
                            if instrument_id in frozen_by_id
                        }
                        repair_exchanges = sorted({
                            frozen_by_id[instrument_id]['exchange']
                            for instrument_id in pending_ids
                            if instrument_id in frozen_by_id
                        }) or parameters['exchanges']
                        redrive_result = await _ca_task_target("corporate_action_observation_service", "backfill_tdx_xdxr_history")(
                            exchanges=repair_exchanges,
                            start_date=parameters['start_date'],
                            end_date=parameters['end_date'],
                            instrument_ids=pending_ids,
                            instrument_date_ranges=repair_ranges,
                            derive_factors=True,
                            repair_universe_mode=parameters['repair_universe_mode'],
                            override_lifecycle_filter=parameters['override_lifecycle_filter'],
                            per_instrument_timeout_sec=per_instrument_timeout_sec,
                            dry_run=False,
                        )
                        pending_summary = (
                            await _ca_task_target("corporate_action_read_service", "get_tdx_xdxr_pending_factor_summary")(
                                start_date=parameters['start_date'],
                                end_date=parameters['end_date'],
                                instrument_ids=completeness_ids,
                            )
                        )
                        quote_failures = int(
                            quote_repair.get('failure_count', 0) or 0
                        )
                        redrive_totals = redrive_result.get('totals') or {}
                        repair_failed = (
                            quote_failures > 0
                            or int(redrive_totals.get('errors', 0) or 0) > 0
                            or int(redrive_totals.get('timeouts', 0) or 0) > 0
                            or int(
                                pending_summary.get('totals', {}).get(
                                    'pending_factors', 0
                                ) or 0
                            ) > 0
                        )
                        pending_repair_stage = {
                            'status': 'partial' if repair_failed else 'success',
                            'totals': {
                                'target_instruments': len(pending_ids),
                                'quote_target_instruments': int(
                                    quote_repair.get('target_count', 0) or 0
                                ),
                                'quote_rows_saved': int(
                                    quote_repair.get('saved_rows', 0) or 0
                                ),
                                'quote_failures': quote_failures,
                                'redriven_factors': int(
                                    redrive_totals.get('derived_factors', 0) or 0
                                ),
                                'remaining_pending_factors': int(
                                    pending_summary.get('totals', {}).get(
                                        'pending_factors', 0
                                    ) or 0
                                ),
                            },
                            'quote_result': quote_repair,
                            'redrive_result': redrive_result,
                        }

                reconciliation = await _ca_task_target("corporate_action_observation_service", "reconcile_tdx_xdxr_history")(
                    start_date=parameters['start_date'],
                    end_date=parameters['end_date'],
                    instrument_ids=completeness_ids,
                )
                result['warnings'].extend(reconciliation.get('warnings') or [])
                pending_totals = pending_summary.get('totals') or {}
                corporate_totals['pending_factors_detected'] = int(
                    corporate_totals.get('pending_factors', 0) or 0
                )
                corporate_totals['pending_factors'] = int(
                    pending_totals.get('pending_factors', 0) or 0
                )
                reconciliation_totals = reconciliation.get('totals') or {}
                lifecycle_totals = result['lifecycle_completeness']['totals']
                completeness_reasons = []
                if int(pending_totals.get('pending_factors', 0) or 0) > 0:
                    completeness_reasons.append('pending_factors')
                if int(
                    lifecycle_totals.get('unresolved_lifecycle_instruments', 0)
                    or 0
                ) > 0:
                    completeness_reasons.append('unresolved_lifecycle_boundaries')
                if int(
                    lifecycle_totals.get('degraded_lifecycle_fallbacks', 0)
                    or 0
                ) > 0:
                    completeness_reasons.append('degraded_lifecycle_fallbacks')
                if corporate_totals['errors'] or corporate_totals['timeouts']:
                    completeness_reasons.append('provider_failures')
                if int(
                    reconciliation_totals.get('reference_factor_change_only', 0)
                    or reconciliation_totals.get('reference_only_events', 0)
                    or 0
                ) > 0:
                    completeness_reasons.append(
                        'reference_factor_changes_unmatched'
                    )
                if int(
                    reconciliation_totals.get('factor_conflicts', 0) or 0
                ) > 0:
                    completeness_reasons.append('factor_conflicts')
                if reconciliation.get('status') == 'unavailable':
                    completeness_reasons.append('reference_evidence_unavailable')

                completeness_samples = []
                completeness_samples.extend(pending_summary.get('samples') or [])
                completeness_samples.extend(
                    reconciliation.get('reference_factor_change_only_samples')
                    or reconciliation.get('reference_only_samples')
                    or []
                )
                completeness_samples.extend(
                    reconciliation.get('factor_conflict_samples') or []
                )
                completeness_samples.extend(
                    result['lifecycle_completeness'].get('samples') or []
                )
                completeness_stage = {
                    'status': 'partial' if completeness_reasons else 'success',
                    'totals': {
                        'persisted_tdx_events': int(
                            reconciliation_totals.get('tdx_events', 0) or 0
                        ),
                        **pending_totals,
                        **lifecycle_totals,
                        'reference_factor_changes': int(
                            reconciliation_totals.get(
                                'reference_factor_changes',
                                reconciliation_totals.get('reference_events', 0),
                            ) or 0
                        ),
                        'exact_factor_matches': int(
                            reconciliation_totals.get('exact_factor_matches', 0)
                            or 0
                        ),
                        'shifted_factor_matches': int(
                            reconciliation_totals.get('shifted_factor_matches', 0)
                            or 0
                        ),
                        'factor_conflicts': int(
                            reconciliation_totals.get('factor_conflicts', 0) or 0
                        ),
                        'reference_factor_change_only': int(
                            reconciliation_totals.get(
                                'reference_factor_change_only',
                                reconciliation_totals.get('reference_only_events', 0),
                            ) or 0
                        ),
                        'tdx_event_only': int(
                            reconciliation_totals.get(
                                'tdx_event_only',
                                reconciliation_totals.get('tdx_only_events', 0),
                            ) or 0
                        ),
                        'calendar_unavailable_instruments': int(
                            reconciliation_totals.get(
                                'calendar_unavailable_instruments', 0
                            ) or 0
                        ),
                    },
                    'reasons': completeness_reasons,
                    'pending': pending_summary,
                    'reconciliation': reconciliation,
                    'lifecycle': result['lifecycle_completeness'],
                    'samples': completeness_samples[:20],
                }

            result['stages']['pending_quote_repair'] = pending_repair_stage
            result['stages']['completeness'] = completeness_stage

            checkpoint.setdefault('stages', {})['quotes_summary'] = quote_stage
            checkpoint.setdefault('stages', {})['corporate_actions_summary'] = {
                'status': corporate_status,
                'totals': corporate_totals,
            }
            checkpoint.setdefault('stages', {})['pending_quote_repair_summary'] = {
                'status': pending_repair_stage.get('status'),
                'reason': pending_repair_stage.get('reason'),
                'totals': pending_repair_stage.get('totals') or {},
            }
            checkpoint.setdefault('stages', {})['completeness_summary'] = {
                'status': completeness_stage.get('status'),
                'totals': completeness_stage.get('totals') or {},
                'reasons': completeness_stage.get('reasons') or [],
            }
            if not parameters['dry_run']:
                checkpoint_store.save(checkpoint)

            if parameters['scan_sources']:
                if result['blockers'] or corporate_status == 'blocked':
                    result['status'] = 'blocked'
                elif corporate_status == 'partial':
                    result['status'] = 'partial'
                else:
                    result['status'] = 'scan_only'
            elif parameters['dry_run']:
                result['status'] = 'dry_run'
            elif result['blockers']:
                result['status'] = 'blocked'
            elif any(
                str((result['stages'].get(name) or {}).get('status')).lower()
                in {'partial', 'failed', 'error'}
                for name in (
                    'master', 'calendar', 'quotes', 'dividends', 'factors',
                    'index_composition', 'security_state', 'price_limits',
                    'corporate_actions', 'pending_quote_repair', 'completeness',
                )
            ):
                result['status'] = 'partial'
            elif any(
                str((result['stages'].get(name) or {}).get('status')).lower()
                == 'unavailable'
                for name in A_SHARE_BACKFILL_OPTIONAL_SCOPES
                if name in parameters['scopes']
            ):
                result['status'] = 'partial'
            else:
                result['status'] = 'success'
            result['failure_samples'] = result['failure_samples'][:20]
            result['warnings'] = result['warnings'][:50]
            result['errors'] = result['errors'][:50]

            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        'name': 'A 股历史全量回补',
                        'status': result['status'],
                        'content': _format_a_share_historical_backfill_report(result),
                        'result': result,
                    },
                    report_type='maintenance_report',
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] A-share historical backfill failed: %s",
                exc,
            )
            failure = {
                'status': 'failed',
                'operation': task_id,
                'dry_run': bool(dry_run),
                'scan_sources': bool(scan_sources),
                'checkpoint_id': checkpoint_id,
                'error': str(exc),
                'stages': result.get('stages', {}) if isinstance(result, dict) else {},
                'blockers': [],
                'warnings': [],
                'errors': [str(exc)],
                'failure_samples': [],
                'parameters': result.get('parameters', {}) if isinstance(result, dict) else {},
            }
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        'name': 'A 股历史全量回补',
                        'status': 'failed',
                        'content': _format_a_share_historical_backfill_report(failure),
                        'result': failure,
                    },
                    report_type='maintenance_report',
                    task_name=task_id,
                    job_config=job_config,
                )
            return failure
        finally:
            self._active_tasks.discard(task_id)
