"""Authoritative service for A-share index master admission and governance.

Extracted from ``data_manager.py`` without importing ``data_manager``, ``api``,
``scheduler``, ``main``, ``utils.task_manager``, ``scripts``, ``tests``, or
``openspec``.
"""

from __future__ import annotations

import asyncio
import json
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Set

from utils.date_utils import get_shanghai_time

from .master_service_common import (
    MasterServiceBase,
    date_from_any,
    date_text,
    read_instrument_master_snapshot,
)


class IndexMasterService(MasterServiceBase):
    """Govern A-share index master admission rules, snapshots, and lifecycle states."""

    HOOK_NAMES = (
        "_get_index_master_governance_config", "_apply_index_master_admission_rules",
        "_classify_index_duplicate_group", "_is_quote_capable_index_master_row",
        "_is_metadata_only_index_master_row", "_csindex_has_active_admission",
        "_get_existing_quote_instrument_ids", "_filter_index_rows_colliding_with_stock_ids",
        "_get_index_master_snapshot", "_build_index_metadata_rows",
        "_date_text", "_date_from_any", "set_source_factory",
    )

    def __init__(
        self,
        db_ops: Any,
        *,
        source_factory: Any = None,
        source_factory_provider: Optional[Callable[[], Any]] = None,
        config: Any = None,
        data_config: Optional[Dict[str, Any]] = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        super().__init__(
            db_ops,
            source_factory=source_factory,
            source_factory_provider=source_factory_provider,
            config=config,
            data_config=data_config,
            hooks=hooks,
        )

    @staticmethod
    def _date_text(value: Any) -> Optional[str]:
        return date_text(value)

    @staticmethod
    def _date_from_any(value: Any) -> Optional[date]:
        return date_from_any(value)

    def _get_index_master_governance_config(self) -> Dict[str, Any]:
        """Return A-share index master-governance config with conservative defaults."""
        default_master_admission = {
            'canonical_key': 'instrument_id',
            'duplicate_key_policy': 'skip_ambiguous',
            'ambiguous_duplicate_action': 'skip',
            'collapse_identical_duplicates': True,
            'conflict_signature_fields': ['name', 'market', 'industry', 'sector', 'metadata.cni_code', 'metadata.full_name'],
        }
        defaults: Dict[str, Any] = {
            'enabled': False, 'run_before_daily_update': True, 'exchanges': ['SSE', 'SZSE'],
            'official_sources': ['cnindex', 'csindex'], 'freshness_threshold_hours': 48,
            'stale_no_quote_trading_days': 10, 'skip_stale_no_quote': True,
            'write_stale_no_quote': False, 'allow_series_inference': True,
            'sample_limit': 10, 'continue_on_failure': True, 'timeout_sec': 120,
            'master_admission': default_master_admission,
        }
        raw_config = self.data_config.get('index_master_governance')
        if not isinstance(raw_config, dict):
            raw_config = self._get_config_nested('data_config.index_master_governance', {})
        if isinstance(raw_config, dict):
            raw_admission = raw_config.get('master_admission')
            defaults.update(raw_config)
            if isinstance(raw_admission, dict):
                defaults['master_admission'] = {**default_master_admission, **raw_admission}
        return defaults

    @staticmethod
    def _get_nested_mapping_value(row: Dict[str, Any], path: str) -> Any:
        value: Any = row
        for part in str(path).split('.'):
            if isinstance(value, dict):
                value = value.get(part)
            else:
                return None
        return value

    def _apply_index_master_admission_rules(
        self, rows: List[Dict[str, Any]], *, config: Dict[str, Any], sample_limit: int,
    ) -> Dict[str, Any]:
        """Apply configurable master-data admission rules before writing instruments."""
        admission = config.get('master_admission') or {}
        canonical_key = admission.get('canonical_key') or 'instrument_id'
        duplicate_policy = str(admission.get('duplicate_key_policy') or 'skip_ambiguous').lower()
        ambiguous_action = str(admission.get('ambiguous_duplicate_action') or 'skip').lower()
        collapse_identical = bool(admission.get('collapse_identical_duplicates', True))
        signature_fields = admission.get('conflict_signature_fields') or [
            'name', 'market', 'industry', 'sector', 'metadata.cni_code', 'metadata.full_name',
        ]

        rows_by_key: Dict[str, List[Dict[str, Any]]] = {}
        missing_key_count = 0
        for row in rows or []:
            key = self._get_nested_mapping_value(row, canonical_key)
            if not key:
                missing_key_count += 1
                continue
            rows_by_key.setdefault(str(key), []).append(row)

        admitted_rows: List[Dict[str, Any]] = []
        ambiguous_groups: List[Dict[str, Any]] = []
        handled_ambiguous_groups: List[Dict[str, Any]] = []
        collapsed_duplicate_rows = 0
        forced_kept_groups = 0
        classify_group = self._hook("_classify_index_duplicate_group", self._classify_index_duplicate_group)

        for key, rows_for_key in rows_by_key.items():
            if len(rows_for_key) == 1:
                admitted_rows.append(rows_for_key[0])
                continue
            signatures = {
                tuple(str(self._get_nested_mapping_value(row, field) or '') for field in signature_fields)
                for row in rows_for_key
            }
            if collapse_identical and len(signatures) == 1:
                admitted_rows.append(rows_for_key[-1])
                collapsed_duplicate_rows += len(rows_for_key) - 1
                continue
            if duplicate_policy in {'keep_first', 'first'}:
                admitted_rows.append(rows_for_key[0])
                forced_kept_groups += 1
                continue
            if duplicate_policy in {'keep_last', 'last'}:
                admitted_rows.append(rows_for_key[-1])
                forced_kept_groups += 1
                continue
            handled_group = classify_group(key=key, rows_for_key=rows_for_key, sample_limit=sample_limit)
            if handled_group.get('handled'):
                admitted_rows.extend(handled_group.get('rows') or [])
                handled_ambiguous_groups.append(handled_group)
                continue
            ambiguous_groups.append({
                'key': key, 'row_count': len(rows_for_key),
                'samples': [
                    {
                        'instrument_id': row.get('instrument_id'), 'symbol': row.get('symbol'),
                        'name': row.get('name'), 'market': row.get('market'),
                        'industry': row.get('industry'),
                        'cni_code': (row.get('metadata') or {}).get('cni_code'),
                    }
                    for row in rows_for_key[:max(1, min(sample_limit or 5, 5))]
                ],
            })
            if ambiguous_action != 'skip':
                continue

        return {
            'rows': admitted_rows, 'missing_key_count': missing_key_count,
            'ambiguous_groups': ambiguous_groups,
            'handled_ambiguous_groups': handled_ambiguous_groups,
            'collapsed_duplicate_rows': collapsed_duplicate_rows,
            'forced_kept_groups': forced_kept_groups,
        }

    def _classify_index_duplicate_group(
        self, *, key: str, rows_for_key: List[Dict[str, Any]], sample_limit: int,
    ) -> Dict[str, Any]:
        """Classify official index duplicate keys into deterministic outcomes."""
        is_quote_capable = self._hook("_is_quote_capable_index_master_row", self._is_quote_capable_index_master_row)
        is_metadata_only = self._hook("_is_metadata_only_index_master_row", self._is_metadata_only_index_master_row)
        quote_rows = [row for row in rows_for_key if is_quote_capable(row)]
        metadata_rows = [row for row in rows_for_key if is_metadata_only(row)]
        sample_rows = [
            {
                'instrument_id': row.get('instrument_id'), 'symbol': row.get('symbol'),
                'name': row.get('name'), 'source': row.get('source'), 'status': row.get('status'),
                'szse_quote_code': (row.get('metadata') or {}).get('szse_quote_code'),
                'cni_code': (row.get('metadata') or {}).get('cni_code'),
            }
            for row in rows_for_key[:max(1, min(sample_limit or 5, 5))]
        ]
        if len(quote_rows) == 1:
            return {
                'handled': True, 'key': key, 'classification': 'single_quote_capable_identity',
                'row_count': len(rows_for_key), 'rows': [quote_rows[0]], 'samples': sample_rows,
            }
        if len(quote_rows) > 1:
            preferred_row, classification = self._select_preferred_quote_variant(quote_rows, key=key)
            if preferred_row is not None:
                return {
                    'handled': True, 'key': key, 'classification': classification,
                    'row_count': len(rows_for_key), 'rows': [preferred_row], 'samples': sample_rows,
                }
        if not quote_rows and len(metadata_rows) == len(rows_for_key):
            return {
                'handled': True, 'key': key, 'classification': 'metadata_only_duplicate_identity',
                'row_count': len(rows_for_key), 'rows': [rows_for_key[-1]], 'samples': sample_rows,
            }
        return {
            'handled': False, 'key': key, 'classification': 'unclassified_duplicate_identity',
            'row_count': len(rows_for_key), 'rows': [], 'samples': sample_rows,
        }

    @staticmethod
    def _select_preferred_quote_variant(rows: List[Dict[str, Any]], *, key: str) -> tuple[Optional[Dict[str, Any]], str]:
        """Pick a deterministic quote identity when official variants share one quote code."""
        if not rows:
            return None, ''
        price_rows = [r for r in rows if str((r.get('metadata') or {}).get('price_return_type') or '').strip() == '价格指数']
        if len(price_rows) == 1:
            return price_rows[0], 'preferred_price_return_quote_identity'
        cny_rows = [r for r in rows if '港币' not in str(r.get('name') or '') and '港币' not in str((r.get('metadata') or {}).get('full_name') or '')]
        if len(cny_rows) == 1:
            return cny_rows[0], 'preferred_non_hkd_quote_identity'
        exact_symbol_rows = [r for r in rows if str(r.get('source_symbol') or r.get('symbol') or '') == str(r.get('symbol') or '')]
        if len(exact_symbol_rows) == 1:
            return exact_symbol_rows[0], 'preferred_exchange_code_quote_identity'
        source_symbol_rows = [r for r in rows if str(r.get('source_symbol') or '') == str(key).split('.')[0]]
        if len(source_symbol_rows) == 1:
            return source_symbol_rows[0], 'preferred_canonical_source_symbol_identity'
        return None, ''

    @staticmethod
    def _is_metadata_only_index_master_row(row: Dict[str, Any]) -> bool:
        if str(row.get('type') or '').lower() != 'index':
            return False
        if str(row.get('status') or '').lower() == 'metadata_only':
            return True
        metadata = row.get('metadata') or {}
        if str(row.get('source') or '').lower() == 'cnindex' and not metadata.get('szse_quote_code'):
            return True
        return row.get('is_active') in (False, 0, '0', 'false', 'False') and row.get('trading_status') in (0, '0', False)

    @staticmethod
    def _is_quote_capable_index_master_row(row: Dict[str, Any]) -> bool:
        if str(row.get('type') or '').lower() != 'index':
            return False
        if str(row.get('status') or '').lower() in {'metadata_only', 'inactive', 'calculation_terminated'}:
            return False
        metadata = row.get('metadata') or {}
        source = str(row.get('source') or '').lower()
        instrument_id = str(row.get('instrument_id') or '')
        if source == 'cnindex':
            quote_code = str(metadata.get('szse_quote_code') or '')
            return bool(len(quote_code) == 6 and quote_code.isdigit() and instrument_id == f'{quote_code}.SZ')
        if source == 'csindex':
            return instrument_id.upper().endswith(('.SH', '.SZ')) and bool(row.get('admission_evidence'))
        return row.get('is_active') in (True, 1, '1', 'true', 'True')

    def _csindex_has_active_admission(
        self, row: Dict[str, Any], *, snapshots_before: Dict[str, Dict[str, Any]],
        config: Dict[str, Any], local_quote_ids: Optional[Set[str]] = None,
    ) -> tuple[bool, str]:
        """Return whether a CSIndex full-list row may enter active quote universe."""
        instrument_id = str(row.get('instrument_id') or '')
        symbol = str(row.get('symbol') or row.get('source_symbol') or '')
        exchange = str(row.get('exchange') or 'SSE').upper()
        snapshot = snapshots_before.get(exchange) or {}
        if instrument_id in (snapshot.get('all_ids') or set()):
            return True, 'local_master_identity'
        if instrument_id in (local_quote_ids or set()):
            return True, 'local_quote_history'
        admission = config.get('master_admission') or {}
        whitelist = {str(item) for item in (config.get('csindex_active_admission_whitelist') or admission.get('csindex_active_admission_whitelist') or [])}
        if instrument_id in whitelist or symbol in whitelist:
            return True, 'configured_whitelist'
        metadata = row.get('metadata') or {}
        evidence = metadata.get('quote_admission_evidence') or row.get('admission_evidence')
        if evidence in {'official_recent_quote', 'fallback_recent_quote', 'local_quote_history'}:
            return True, str(evidence)
        return False, 'reference_only_no_quote_evidence'

    async def _get_existing_quote_instrument_ids(self, instrument_ids: List[str]) -> Set[str]:
        """Return instrument IDs with any local quote rows, batched for admission checks."""
        candidate_ids = sorted({str(item) for item in instrument_ids or [] if item})
        if not candidate_ids:
            return set()
        found_ids: Set[str] = set()
        for offset in range(0, len(candidate_ids), 500):
            chunk = candidate_ids[offset:offset + 500]
            params = {f'id_{idx}': instrument_id for idx, instrument_id in enumerate(chunk)}
            placeholders = ','.join(f':id_{idx}' for idx in range(len(chunk)))
            rows = await self.db_ops.execute_read_query(
                f"SELECT DISTINCT instrument_id FROM daily_quotes WHERE instrument_id IN ({placeholders})",
                params,
            )
            for row in rows or []:
                if row.get('instrument_id'):
                    found_ids.add(str(row.get('instrument_id')))
        return found_ids

    async def _filter_index_rows_colliding_with_stock_ids(
        self, rows: List[Dict[str, Any]], *, result: Dict[str, Any], sample_limit: int,
    ) -> List[Dict[str, Any]]:
        """Drop index upserts that would overwrite existing stock instrument IDs."""
        candidate_ids = sorted({str(r.get('instrument_id')) for r in rows or [] if str(r.get('type') or '').lower() == 'index' and r.get('instrument_id')})
        if not candidate_ids:
            return rows
        stock_ids: Set[str] = set()
        for offset in range(0, len(candidate_ids), 200):
            chunk = candidate_ids[offset:offset + 200]
            params = {f'id_{idx}': instrument_id for idx, instrument_id in enumerate(chunk)}
            placeholders = ','.join(f':id_{idx}' for idx in range(len(chunk)))
            found = await self.db_ops.execute_read_query(
                f"SELECT instrument_id FROM instruments WHERE type = 'stock' AND instrument_id IN ({placeholders})",
                params,
            )
            for row in found or []:
                if row.get('instrument_id'):
                    stock_ids.add(str(row.get('instrument_id')))
        if not stock_ids:
            return rows
        kept: List[Dict[str, Any]] = []
        summary = result.setdefault('summary', {})
        summary['stock_collision_index_rows_skipped'] = int(summary.get('stock_collision_index_rows_skipped', 0) or 0) + len(stock_ids)
        for row in rows:
            instrument_id = str(row.get('instrument_id') or '')
            if instrument_id in stock_ids and str(row.get('type') or '').lower() == 'index':
                if len(summary.setdefault('handled_samples', [])) < sample_limit:
                    summary['handled_samples'].append({
                        'instrument_id': instrument_id, 'state': 'stock_collision_skipped',
                        'source': row.get('source'), 'name': row.get('name'),
                    })
                continue
            kept.append(row)
        return kept

    async def _get_index_master_snapshot(self, exchange: str) -> Dict[str, Any]:
        """Read a compact index master snapshot for one exchange."""
        return await read_instrument_master_snapshot(
            self.db_ops, exchange, instrument_type="index", include_trading_status=True,
        )

    def _build_index_metadata_rows(self, rows: List[Dict[str, Any]], *, raw_snapshot_hash: Optional[str] = None) -> List[Dict[str, Any]]:
        metadata_rows: List[Dict[str, Any]] = []
        for row in rows or []:
            instrument_id = row.get('instrument_id')
            if not instrument_id:
                continue
            metadata_rows.append({
                'instrument_id': instrument_id, 'exchange': row.get('exchange') or 'SZSE',
                'product_type': 'index', 'research_scope': 'include',
                'canonical_instrument_id': instrument_id, 'is_canonical': True,
                'counter_currency': row.get('currency') or 'CNY',
                'official_lifecycle_source': row.get('official_lifecycle_source'),
                'source_url': row.get('source_url'),
                'raw_snapshot_hash': raw_snapshot_hash or row.get('raw_snapshot_hash'),
                'parser_version': row.get('parser_version'), 'metadata': row.get('metadata') or {},
            })
        return metadata_rows

    async def sync_index_master(
        self, exchanges: Optional[List[str]] = None, *, target_date: Optional[date] = None, timeout_sec: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Govern A-share index master data and lifecycle states before quote updates."""
        config = self._hook("_get_index_master_governance_config", self._get_index_master_governance_config)()
        dt_text = self._hook("_date_text", self._date_text)
        dt_from_any = self._hook("_date_from_any", self._date_from_any)
        get_snapshot = self._hook("_get_index_master_snapshot", self._get_index_master_snapshot)
        get_existing_quote_ids = self._hook("_get_existing_quote_instrument_ids", self._get_existing_quote_instrument_ids)
        csindex_has_admission = self._hook("_csindex_has_active_admission", self._csindex_has_active_admission)
        apply_admission_rules = self._hook("_apply_index_master_admission_rules", self._apply_index_master_admission_rules)
        filter_stock_collisions = self._hook("_filter_index_rows_colliding_with_stock_ids", self._filter_index_rows_colliding_with_stock_ids)
        build_metadata_rows = self._hook("_build_index_metadata_rows", self._build_index_metadata_rows)

        started_at = get_shanghai_time()
        configured_exchanges = [str(ex).upper() for ex in (config.get('exchanges') or ['SSE', 'SZSE'])]
        sync_exchanges = [str(ex).upper() for ex in (exchanges or configured_exchanges) if str(ex).upper() in set(configured_exchanges)]
        sample_limit = max(0, int(config.get('sample_limit', 10) or 0))
        effective_timeout = timeout_sec if timeout_sec is not None else config.get('timeout_sec')

        result: Dict[str, Any] = {
            'status': 'success', 'action': 'index_master_governance',
            'started_at': started_at.isoformat(), 'finished_at': None, 'elapsed_sec': 0.0,
            'source_priority': list(config.get('official_sources') or ['cnindex', 'csindex']),
            'exchanges': {},
            'summary': {
                'exchanges': sync_exchanges, 'master_rows_saved': 0, 'evidence_rows_saved': 0,
                'direct_terminated_count': 0, 'inferred_terminated_count': 0,
                'stale_no_quote_count': 0, 'stale_no_quote_written_count': 0,
                'terminal_boundary_inferred_count': 0, 'terminal_boundary_missing_count': 0,
                'metadata_only_legacy_deactivated_count': 0, 'invalid_quote_code_deactivated_count': 0,
                'reactivated_count': 0, 'lifecycle_skip_count': 0, 'active_count': 0,
                'ambiguous_master_duplicate_groups_skipped': 0,
                'handled_ambiguous_master_duplicate_groups': 0,
                'collapsed_duplicate_master_rows': 0, 'csindex_active_admitted_count': 0,
                'csindex_reference_only_count': 0, 'stock_collision_index_rows_skipped': 0,
                'source_usage': {}, 'samples': [], 'handled_samples': [],
            },
            'warnings': [], 'errors': [],
        }

        if not config.get('enabled', False):
            result.update({'status': 'skipped', 'reason': 'disabled_by_config', 'finished_at': get_shanghai_time().isoformat()})
            return result
        if not sync_exchanges:
            result.update({'status': 'skipped', 'reason': 'no_supported_exchange_in_update_scope', 'finished_at': get_shanghai_time().isoformat()})
            return result

        source_factory = await self._ensure_source_factory()

        async def _source(base_name: str) -> Any:
            source = None
            if hasattr(source_factory, 'get_source_instance'):
                source = source_factory.get_source_instance(base_name, region='a_stock')
            elif hasattr(source_factory, '_get_source_instance'):
                source = source_factory._get_source_instance(base_name, region='a_stock')
            if source is None and hasattr(source_factory, 'ensure_source_ready'):
                source = await source_factory.ensure_source_ready(base_name, region='a_stock')
            return source

        cnindex_source = await _source('cnindex')
        csindex_source = await _source('csindex') if 'SSE' in sync_exchanges else None
        if cnindex_source is None:
            result['warnings'].append('cnindex source unavailable for index governance')
        if 'SSE' in sync_exchanges and csindex_source is None:
            result['warnings'].append('csindex source unavailable for SSE/CSI index governance')

        snapshots_before: Dict[str, Dict[str, Any]] = {ex: await get_snapshot(ex) for ex in sync_exchanges}
        official_rows: List[Dict[str, Any]] = []
        cnindex_snapshot = None
        if cnindex_source is not None and any(ex in sync_exchanges for ex in ('SZSE', 'SSE')):
            try:
                fetch_coro = cnindex_source.get_index_master_snapshot()
                cnindex_snapshot = await (asyncio.wait_for(fetch_coro, timeout=effective_timeout) if effective_timeout else fetch_coro)
                official_rows.extend([row for row in (cnindex_snapshot.rows or []) if row.get('exchange') in sync_exchanges])
                result['summary']['source_usage']['cnindex'] = len(official_rows)
            except asyncio.TimeoutError:
                result['warnings'].append(f'cnindex index master fetch timed out after {effective_timeout}s')
            except Exception as exc:
                result['warnings'].append(f'cnindex index master fetch failed: {exc}')

        csindex_snapshot = None
        if csindex_source is not None and 'SSE' in sync_exchanges:
            try:
                fetch_coro = csindex_source.get_index_master_snapshot()
                csindex_snapshot = await (asyncio.wait_for(fetch_coro, timeout=effective_timeout) if effective_timeout else fetch_coro)
                csindex_rows = [row for row in (csindex_snapshot.rows or []) if row.get('exchange') in sync_exchanges]
                result['summary']['source_usage']['csindex'] = len(csindex_rows)
                csindex_local_quote_ids = await get_existing_quote_ids([str(r.get('instrument_id') or '') for r in csindex_rows])
                for row in csindex_rows:
                    admitted, evidence = csindex_has_admission(
                        row, snapshots_before=snapshots_before, config=config, local_quote_ids=csindex_local_quote_ids,
                    )
                    if not admitted:
                        result['summary']['csindex_reference_only_count'] += 1
                        if len(result['summary']['handled_samples']) < sample_limit:
                            result['summary']['handled_samples'].append({
                                'instrument_id': row.get('instrument_id'), 'state': 'csindex_reference_only',
                                'source': 'csindex', 'reason': evidence,
                            })
                        continue
                    admitted_row = dict(row)
                    admitted_row['admission_evidence'] = evidence
                    metadata = dict(admitted_row.get('metadata') or {})
                    metadata['admission_evidence'] = evidence
                    admitted_row['metadata'] = metadata
                    official_rows.append(admitted_row)
                    result['summary']['csindex_active_admitted_count'] += 1
            except asyncio.TimeoutError:
                result['warnings'].append(f'csindex index master fetch timed out after {effective_timeout}s')
            except Exception as exc:
                result['warnings'].append(f'csindex index master fetch failed: {exc}')

        if official_rows:
            admission_result = apply_admission_rules(official_rows, config=config, sample_limit=sample_limit)
            ambiguous_groups = admission_result['ambiguous_groups']
            if admission_result['missing_key_count']:
                result['warnings'].append(f"cnindex index master snapshot has {admission_result['missing_key_count']} rows missing admission key")
            if admission_result['collapsed_duplicate_rows']:
                result['summary']['collapsed_duplicate_master_rows'] += admission_result['collapsed_duplicate_rows']
            handled_groups = admission_result.get('handled_ambiguous_groups') or []
            if handled_groups:
                result['summary']['handled_ambiguous_master_duplicate_groups'] += len(handled_groups)
                for group in handled_groups[:sample_limit]:
                    if len(result['summary']['handled_samples']) >= sample_limit:
                        break
                    result['summary']['handled_samples'].append({
                        'instrument_id': group.get('key'), 'state': 'handled_ambiguous_master_duplicate',
                        'classification': group.get('classification'), 'row_count': group.get('row_count'),
                    })
            if ambiguous_groups:
                result['summary']['ambiguous_master_duplicate_groups_skipped'] += len(ambiguous_groups)
                sample_ids = ','.join(sorted(str(g['key']) for g in ambiguous_groups)[:sample_limit or 5])
                result['warnings'].append(f'index master admission has {len(ambiguous_groups)} unhandled ambiguous duplicate key groups: {sample_ids}')
            official_rows = await filter_stock_collisions(admission_result['rows'], result=result, sample_limit=sample_limit)
            if official_rows:
                saved = await self.db_ops.save_instruments_batch(official_rows)
                if saved:
                    result['summary']['master_rows_saved'] += len(official_rows)
                else:
                    result['warnings'].append('index master rows were not saved')
                metadata_rows = build_metadata_rows(
                    official_rows,
                    raw_snapshot_hash=getattr(cnindex_snapshot, 'raw_snapshot_hash', None) or getattr(csindex_snapshot, 'raw_snapshot_hash', None),
                )
                result['summary']['metadata_rows_saved'] = await self.db_ops.save_instrument_master_metadata_batch(metadata_rows)
                legacy_metadata_only_rows: List[Dict[str, Any]] = []
                seen_legacy_metadata_ids: Set[str] = set()
                for row in official_rows:
                    if str(row.get('exchange') or '').upper() != 'SZSE' or str(row.get('source') or '').lower() != 'cnindex':
                        continue
                    metadata = row.get('metadata') or {}
                    if metadata.get('szse_quote_code'):
                        continue
                    code = str(row.get('source_symbol') or row.get('symbol') or '').strip()
                    if len(code) != 6 or not code.isdigit():
                        continue
                    legacy_id = f'{code}.SZ'
                    before_row = snapshots_before.get('SZSE', {}).get('rows_by_id', {}).get(legacy_id)
                    if legacy_id == row.get('instrument_id') or not before_row or str(before_row.get('source') or '').lower() != 'cnindex':
                        continue
                    seen_legacy_metadata_ids.add(legacy_id)
                    legacy_metadata_only_rows.append({
                        'instrument_id': legacy_id, 'symbol': code, 'exchange': 'SZSE',
                        'lifecycle_state': 'metadata_only', 'event_type': 'cnindex_metadata_only_identity',
                        'confidence': 'official_master_metadata_only', 'source': 'cnindex_index_list',
                        'parser_version': row.get('parser_version'),
                        'raw_snapshot_hash': getattr(cnindex_snapshot, 'raw_snapshot_hash', None),
                        'diagnostics': {
                            'canonical_metadata_instrument_id': row.get('instrument_id'),
                            'name': row.get('name'), 'market': row.get('market'),
                            'industry': row.get('industry'), 'sector': row.get('sector'),
                            'cni_code': metadata.get('cni_code'),
                        },
                    })
                persisted_metadata_only_rows = await self.db_ops.execute_read_query(
                    """
                    SELECT i.instrument_id, i.symbol, i.name, i.exchange, i.market,
                           i.industry, i.sector, i.source, m.metadata_json
                    FROM instruments i
                    JOIN instrument_master_metadata m ON m.instrument_id = i.instrument_id
                    WHERE i.exchange = 'SZSE' AND i.type = 'index' AND i.is_active = 1
                      AND COALESCE(i.trading_status, 1) = 1
                      AND lower(COALESCE(i.source, '')) IN ('cnindex', 'cnindex_index_list')
                      AND i.instrument_id = i.symbol || '.SZ'
                      AND COALESCE(json_extract(m.metadata_json, '$.metadata.szse_quote_code'), '') = ''
                      AND COALESCE(json_extract(m.metadata_json, '$.metadata.cni_code'), '') != ''
                    """
                )
                for persisted in persisted_metadata_only_rows or []:
                    legacy_id = persisted.get('instrument_id')
                    if not legacy_id or legacy_id in seen_legacy_metadata_ids:
                        continue
                    try:
                        metadata_payload = json.loads(persisted.get('metadata_json') or '{}')
                    except Exception:
                        metadata_payload = {}
                    metadata = metadata_payload.get('metadata') if isinstance(metadata_payload, dict) else {}
                    if not isinstance(metadata, dict):
                        metadata = {}
                    cni_code = metadata.get('cni_code')
                    seen_legacy_metadata_ids.add(legacy_id)
                    legacy_metadata_only_rows.append({
                        'instrument_id': legacy_id, 'symbol': persisted.get('symbol'),
                        'exchange': persisted.get('exchange') or 'SZSE',
                        'lifecycle_state': 'metadata_only', 'event_type': 'cnindex_metadata_only_identity',
                        'confidence': 'official_master_metadata_only', 'source': 'cnindex_index_list',
                        'parser_version': metadata_payload.get('parser_version') if isinstance(metadata_payload, dict) else None,
                        'raw_snapshot_hash': metadata_payload.get('raw_snapshot_hash') if isinstance(metadata_payload, dict) else None,
                        'diagnostics': {
                            'canonical_metadata_instrument_id': cni_code, 'name': persisted.get('name'),
                            'market': persisted.get('market') or metadata.get('index_family'),
                            'industry': persisted.get('industry') or metadata.get('index_category'),
                            'sector': persisted.get('sector') or metadata.get('coverage_scope'),
                            'cni_code': cni_code,
                        },
                    })
                if legacy_metadata_only_rows:
                    result['summary']['evidence_rows_saved'] += await self.db_ops.save_index_lifecycle_evidence(legacy_metadata_only_rows)
                    for row in legacy_metadata_only_rows:
                        if await self.db_ops.mark_index_lifecycle_state(row.get('instrument_id'), lifecycle_state='metadata_only', source='cnindex_index_list'):
                            result['summary']['metadata_only_legacy_deactivated_count'] += 1
                            if len(result['summary']['samples']) < sample_limit:
                                result['summary']['samples'].append({
                                    'instrument_id': row.get('instrument_id'), 'state': 'metadata_only',
                                    'confidence': row.get('confidence'),
                                    'canonical_metadata_instrument_id': row.get('diagnostics', {}).get('canonical_metadata_instrument_id'),
                                })
                invalid_quote_code_rows: List[Dict[str, Any]] = []
                for instrument_id, before_row in (snapshots_before.get('SZSE', {}).get('rows_by_id', {}) or {}).items():
                    if str(before_row.get('source') or '').lower() not in {'cnindex', 'cnindex_index_list'}:
                        continue
                    if before_row.get('is_active') not in (True, 1, '1', 'true', 'True') or before_row.get('trading_status') in (0, '0', False):
                        continue
                    if not str(instrument_id).upper().endswith('.SZ'):
                        continue
                    quote_symbol = str(instrument_id).rsplit('.', 1)[0]
                    if len(quote_symbol) == 6 and quote_symbol.isdigit():
                        continue
                    invalid_quote_code_rows.append({
                        'instrument_id': instrument_id, 'symbol': before_row.get('symbol') or quote_symbol,
                        'exchange': 'SZSE', 'lifecycle_state': 'metadata_only',
                        'event_type': 'cnindex_invalid_quote_code_identity',
                        'confidence': 'invalid_exchange_quote_code', 'source': 'cnindex_index_list',
                        'parser_version': 'official-index-source-v1',
                        'diagnostics': {
                            'name': before_row.get('name'), 'source': before_row.get('source'),
                            'quote_symbol': quote_symbol, 'reason': 'szse_quote_code_must_be_six_digits',
                        },
                    })
                if invalid_quote_code_rows:
                    result['summary']['evidence_rows_saved'] += await self.db_ops.save_index_lifecycle_evidence(invalid_quote_code_rows)
                    for row in invalid_quote_code_rows:
                        if await self.db_ops.mark_index_lifecycle_state(row.get('instrument_id'), lifecycle_state='metadata_only', source='cnindex_index_list'):
                            result['summary']['invalid_quote_code_deactivated_count'] += 1
                            if len(result['summary']['samples']) < sample_limit:
                                result['summary']['samples'].append({
                                    'instrument_id': row.get('instrument_id'), 'state': 'metadata_only',
                                    'confidence': row.get('confidence'), 'reason': row.get('diagnostics', {}).get('reason'),
                                })

        evidence_rows: List[Dict[str, Any]] = []
        if cnindex_source is not None:
            try:
                fetch_coro = cnindex_source.get_lifecycle_evidence()
                evidence_rows = await (asyncio.wait_for(fetch_coro, timeout=effective_timeout) if effective_timeout else fetch_coro)
            except asyncio.TimeoutError:
                result['warnings'].append(f'cnindex lifecycle evidence fetch timed out after {effective_timeout}s')
            except Exception as exc:
                result['warnings'].append(f'cnindex lifecycle evidence fetch failed: {exc}')

        direct_evidence = [r for r in evidence_rows if r.get('exchange') in sync_exchanges and r.get('lifecycle_state') == 'calculation_terminated']

        def _quote_candidate_ids(row: Dict[str, Any]) -> List[str]:
            suffix = {'SSE': 'SH', 'SZSE': 'SZ', 'BSE': 'BJ'}.get(str(row.get('exchange') or '').upper())
            candidates: List[str] = []

            def _add(val: Any) -> None:
                text = str(val or '').strip().upper()
                if text and text not in candidates:
                    candidates.append(text)

            _add(row.get('instrument_id'))
            if suffix:
                for key in ('matched_code', 'symbol'):
                    code = str(row.get(key) or '').strip()
                    if len(code) == 6 and code.isdigit():
                        _add(f'{code}.{suffix}')
            return candidates

        direct_evidence_missing_boundary: List[Dict[str, Any]] = []
        for row in direct_evidence:
            if dt_from_any(row.get('last_quote_date')):
                continue
            effective_date = dt_from_any(row.get('effective_date'))
            latest_quote = None
            latest_quote_instrument_id = None
            for candidate_id in _quote_candidate_ids(row):
                try:
                    candidate_latest = await self.db_ops.get_latest_quote_date(candidate_id)
                except Exception:
                    candidate_latest = None
                if not dt_from_any(candidate_latest):
                    continue
                latest_quote = candidate_latest
                latest_quote_instrument_id = candidate_id
                break
            latest_date = dt_from_any(latest_quote)
            if latest_date and (effective_date is None or latest_date <= effective_date):
                row['last_quote_date'] = latest_date
                row['confidence'] = 'direct_lifecycle_local_quote_boundary'
                diagnostics = row.get('diagnostics') if isinstance(row.get('diagnostics'), dict) else {}
                row['diagnostics'] = {
                    **diagnostics,
                    'terminal_boundary_inference': 'local_latest_quote_on_or_before_effective_date',
                    'latest_quote_date': latest_date.isoformat(),
                    'quote_boundary_instrument_id': latest_quote_instrument_id,
                }
                result['summary']['terminal_boundary_inferred_count'] += 1
            else:
                direct_evidence_missing_boundary.append(row)
        if direct_evidence_missing_boundary:
            result['summary']['terminal_boundary_missing_count'] += len(direct_evidence_missing_boundary)
            result['warnings'].append(f"index terminal quote boundary missing for {len(direct_evidence_missing_boundary)} direct lifecycle evidence rows")
        if direct_evidence:
            result['summary']['evidence_rows_saved'] += await self.db_ops.save_index_lifecycle_evidence(direct_evidence)

        direct_applied = 0
        for row in direct_evidence:
            if await self.db_ops.mark_index_lifecycle_state(
                row.get('instrument_id'), lifecycle_state='calculation_terminated',
                source=row.get('source') or 'cnindex_announcement',
                effective_date=row.get('effective_date'), last_quote_date=row.get('last_quote_date'),
            ):
                direct_applied += 1
                if len(result['summary']['samples']) < sample_limit:
                    result['summary']['samples'].append({
                        'instrument_id': row.get('instrument_id'), 'state': 'calculation_terminated',
                        'confidence': row.get('confidence') or 'direct',
                        'effective_date': dt_text(row.get('effective_date')), 'evidence_url': row.get('evidence_url'),
                    })
        result['summary']['direct_terminated_count'] = direct_applied

        inferred_rows: List[Dict[str, Any]] = []
        if config.get('allow_series_inference', True):
            current_ids: Set[str] = set()
            for exchange in sync_exchanges:
                current_ids.update((await get_snapshot(exchange))['all_ids'])
            for row in direct_evidence:
                code = str(row.get('matched_code') or row.get('symbol') or '').strip()
                if len(code) != 6 or not code.startswith('9'):
                    continue
                paired_code = '4' + code[1:]
                paired_id = f'{paired_code}.SZ'
                if paired_id not in current_ids and not any(item.get('instrument_id') == paired_id for item in official_rows):
                    continue
                latest_quote = await self.db_ops.get_latest_quote_date(paired_id)
                effective_date = dt_from_any(row.get('effective_date'))
                latest_date = dt_from_any(latest_quote)
                if effective_date is None or latest_date is None or latest_date > effective_date:
                    continue
                inferred_rows.append({
                    'instrument_id': paired_id, 'symbol': paired_code, 'exchange': 'SZSE',
                    'lifecycle_state': 'calculation_terminated', 'event_type': 'series_inferred_calculation_terminated',
                    'effective_date': effective_date, 'last_quote_date': latest_date,
                    'announcement_date': row.get('announcement_date'), 'announcement_title': row.get('announcement_title'),
                    'evidence_url': row.get('evidence_url'), 'matched_code': code,
                    'confidence': 'series_inferred', 'source': 'cnindex_announcement_series_inference',
                    'parser_version': row.get('parser_version'), 'raw_snapshot_hash': row.get('raw_snapshot_hash'),
                    'diagnostics': {'direct_code': code, 'paired_code': paired_code, 'latest_quote_date': latest_date.isoformat()},
                })

        if inferred_rows:
            result['summary']['evidence_rows_saved'] += await self.db_ops.save_index_lifecycle_evidence(inferred_rows)
        inferred_applied = 0
        for row in inferred_rows:
            if await self.db_ops.mark_index_lifecycle_state(
                row.get('instrument_id'), lifecycle_state='calculation_terminated',
                source=row.get('source') or 'cnindex_announcement_series_inference',
                effective_date=row.get('effective_date'), last_quote_date=row.get('last_quote_date'),
            ):
                inferred_applied += 1
                if len(result['summary']['samples']) < sample_limit:
                    result['summary']['samples'].append({
                        'instrument_id': row.get('instrument_id'), 'state': 'calculation_terminated',
                        'confidence': 'series_inferred', 'effective_date': dt_text(row.get('effective_date')),
                        'last_quote_date': dt_text(row.get('last_quote_date')),
                    })
        result['summary']['inferred_terminated_count'] = inferred_applied

        stale_rows: List[Dict[str, Any]] = []
        stale_days = int(config.get('stale_no_quote_trading_days', 10) or 10)
        reference_date = target_date or get_shanghai_time().date()
        cutoff_date = reference_date - timedelta(days=stale_days)
        for exchange in sync_exchanges:
            snapshot = await get_snapshot(exchange)
            for instrument_id in sorted(snapshot['active_ids']):
                latest_date = dt_from_any(await self.db_ops.get_latest_quote_date(instrument_id))
                if latest_date is None or latest_date >= cutoff_date:
                    continue
                stale_rows.append({
                    'instrument_id': instrument_id,
                    'symbol': (snapshot['rows_by_id'].get(instrument_id) or {}).get('symbol'),
                    'exchange': exchange, 'lifecycle_state': 'stale_no_quote', 'event_type': 'stale_no_quote',
                    'last_quote_date': latest_date, 'confidence': 'quote_gap', 'source': 'local_quote_freshness',
                    'diagnostics': {'cutoff_date': cutoff_date.isoformat(), 'reference_date': reference_date.isoformat()},
                })

        result['summary']['stale_no_quote_count'] = len(stale_rows)
        if stale_rows and config.get('write_stale_no_quote', False):
            result['summary']['evidence_rows_saved'] += await self.db_ops.save_index_lifecycle_evidence(stale_rows)
            for row in stale_rows:
                if await self.db_ops.mark_index_lifecycle_state(
                    row.get('instrument_id'), lifecycle_state='stale_no_quote',
                    source='local_quote_freshness', last_quote_date=row.get('last_quote_date'),
                ):
                    result['summary']['stale_no_quote_written_count'] += 1
        for row in stale_rows[:sample_limit]:
            if len(result['summary']['samples']) >= sample_limit:
                break
            result['summary']['samples'].append({
                'instrument_id': row.get('instrument_id'), 'state': 'stale_no_quote',
                'confidence': row.get('confidence'), 'last_quote_date': dt_text(row.get('last_quote_date')),
            })

        reactivated = 0
        if cnindex_source is not None:
            stale_marked = await self.db_ops.execute_read_query(
                "SELECT instrument_id, symbol FROM instruments WHERE type = 'index' AND status = 'stale_no_quote' ORDER BY updated_at ASC LIMIT :limit",
                {'limit': sample_limit},
            )
            for row in stale_marked:
                instrument_id = row.get('instrument_id')
                try:
                    rows = await cnindex_source.get_daily_data(
                        instrument_id, row.get('symbol') or instrument_id,
                        datetime.combine(reference_date, datetime.min.time()),
                        datetime.combine(reference_date, datetime.max.time()), instrument_type='index',
                    )
                except Exception:
                    rows = []
                if rows and await self.db_ops.mark_index_lifecycle_state(
                    instrument_id, lifecycle_state='active_quote',
                    source='cnindex_quote_recheck', last_quote_date=reference_date,
                ):
                    reactivated += 1
        result['summary']['reactivated_count'] = reactivated

        for exchange in sync_exchanges:
            after = await get_snapshot(exchange)
            before = snapshots_before.get(exchange, {})
            result['summary']['active_count'] += int(after.get('active_count', 0) or 0)
            result['exchanges'][exchange] = {
                'status': 'success',
                'before': {'total_count': before.get('total_count', 0), 'active_count': before.get('active_count', 0), 'status_counts': before.get('status_counts', {})},
                'after': {
                    'total_count': after.get('total_count', 0), 'active_count': after.get('active_count', 0),
                    'inactive_count': after.get('inactive_count', 0), 'status_counts': after.get('status_counts', {}),
                    'source_counts': after.get('source_counts', {}),
                },
                'warnings': [], 'errors': [],
            }

        result['summary']['lifecycle_skip_count'] = (
            result['summary']['direct_terminated_count']
            + result['summary']['inferred_terminated_count']
            + result['summary']['stale_no_quote_written_count']
            + result['summary']['metadata_only_legacy_deactivated_count']
            + result['summary']['invalid_quote_code_deactivated_count']
        )
        if result['warnings']:
            result['status'] = 'warning'
        if result['errors']:
            result['status'] = 'error'
        finished_at = get_shanghai_time()
        result['finished_at'] = finished_at.isoformat()
        result['elapsed_sec'] = round((finished_at - started_at).total_seconds(), 3)
        return result


__all__ = ["IndexMasterService"]
