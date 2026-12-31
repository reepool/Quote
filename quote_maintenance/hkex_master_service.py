"""Authoritative service for HKEX instrument master sync and manual-review evidence.

Extracted from ``data_manager.py`` without importing ``data_manager``, ``api``,
``scheduler``, ``main``, ``utils.task_manager``, ``scripts``, ``tests``, or
``openspec``.
"""

from __future__ import annotations

import asyncio
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from utils.date_utils import get_shanghai_time

from .master_service_common import (
    MasterServiceBase,
    build_official_announcement_acquisition_service,
    parse_master_updated_at,
    read_instrument_master_snapshot,
)


class HkexMasterService(MasterServiceBase):
    """Manage HKEX stock master sync, manual-review evidence, and current universe."""

    HOOK_NAMES = (
        "_get_hkex_instrument_master_sync_config", "_read_hkex_master_file",
        "_read_hkex_master_binary_file", "_get_hkex_manual_review_path",
        "_load_hkex_manual_review_entries", "_get_hkex_local_master_rows",
        "_attach_hkex_local_expected_resume_dates", "_get_hkex_quote_availability_rows",
        "_scan_hkex_trading_status_announcements", "_fetch_hkex_instrument_master_sources",
        "_merge_hkex_official_active_rows", "_build_hkex_metadata_rows",
        "_filter_hkex_safe_write_rows", "_get_instrument_master_snapshot",
        "_parse_master_updated_at", "_build_official_announcement_acquisition_service",
        "run_master_governance_for_job", "set_source_factory",
    )

    def __init__(
        self,
        db_ops: Any,
        *,
        source_factory: Any = None,
        source_factory_provider: Optional[Callable[[], Any]] = None,
        config: Any = None,
        data_config: Optional[Dict[str, Any]] = None,
        research_config: Any = None,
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

    async def _default_get_instrument_master_snapshot(self, exchange: str) -> Dict[str, Any]:
        return await read_instrument_master_snapshot(self.db_ops, exchange, instrument_type="stock")

    def _get_hkex_instrument_master_sync_config(self) -> Dict[str, Any]:
        """Return HKEX-specific master sync config with audit-first defaults."""
        defaults: Dict[str, Any] = {
            'enabled': False, 'mode': 'audit_only', 'timeout_sec': 120,
            'official_securities_list_url': 'https://www.hkex.com.hk/eng/services/trading/securities/securitieslists/ListOfSecurities.xlsx',
            'official_securities_list_file': '',
            'hkexnews_active_list_url': 'https://www.hkexnews.hk/ncms/script/eds/activestock_sehk_e.json',
            'hkexnews_active_list_file': '',
            'hkexnews_delisted_list_url': 'https://www.hkexnews.hk/ncms/script/eds/inactivestock_sehk_e.json',
            'hkexnews_delisted_list_file': '',
            'hkexnews_suspension_main_board_url': 'https://www2.hkexnews.hk/-/media/HKEXnews/Homepage/Exchange-Reports/Prolonged-Suspension-Status-Report/psuspenrep_mb.pdf',
            'hkexnews_suspension_gem_url': 'https://www2.hkexnews.hk/-/media/HKEXnews/Homepage/Exchange-Reports/Prolonged-Suspension-Status-Report/psuspenrep_gem.pdf',
            'hkexnews_suspension_main_board_file': '', 'hkexnews_suspension_gem_file': '',
            'manual_review_file': 'data/hkex_manual_review.json',
            'akshare_spot_file': '', 'eastmoney_profile_file': '',
            'fetch_supplemental_live': False, 'write_review_discrepancies': True,
            'allowed_product_types': ['ordinary_equity', 'reit', 'etf'],
            'pdf_profile': '', 'trading_status_announcement_scan_enabled': True,
            'trading_status_lookback_months': 8, 'trading_status_scan_max_pages': 20,
        }
        raw_config = self.data_config.get('hkex_instrument_master_sync')
        if not isinstance(raw_config, dict):
            raw_config = self._get_config_nested('data_config.hkex_instrument_master_sync', {})
        if isinstance(raw_config, dict):
            defaults.update(raw_config)
        return defaults

    def _read_hkex_master_file(self, file_path: Optional[str]) -> Optional[str]:
        if not file_path:
            return None
        path = Path(str(file_path))
        if not path.is_absolute():
            path = Path.cwd() / path
        return path.read_text(encoding="utf-8-sig") if path.exists() else None

    def _read_hkex_master_binary_file(self, file_path: Optional[str]) -> Optional[bytes]:
        if not file_path:
            return None
        path = Path(str(file_path))
        if not path.is_absolute():
            path = Path.cwd() / path
        return path.read_bytes() if path.exists() else None

    def _get_hkex_manual_review_path(self) -> Path:
        config = self._hook("_get_hkex_instrument_master_sync_config", self._get_hkex_instrument_master_sync_config)()
        path = Path(str(config.get('manual_review_file') or 'data/hkex_manual_review.json'))
        return path if path.is_absolute() else Path.cwd() / path

    def _load_hkex_manual_review_entries(self) -> Tuple[Path, List[Dict[str, Any]]]:
        path = self._hook("_get_hkex_manual_review_path", self._get_hkex_manual_review_path)()
        entries: List[Dict[str, Any]] = []
        if path.exists():
            try:
                payload = json.loads(path.read_text(encoding='utf-8-sig') or '[]')
                if isinstance(payload, dict):
                    payload = payload.get('reviews') or payload.get('rows') or payload.get('data') or []
                if isinstance(payload, list):
                    entries = [item for item in payload if isinstance(item, dict)]
            except Exception as exc:
                raise ValueError(f"invalid HKEX manual review file {path}: {exc}") from exc
        return path, entries

    async def get_hkex_manual_review_evidence(self, *, limit: int = 100) -> Dict[str, Any]:
        """Return recently stored HKEX manual-review lifecycle evidence."""
        path, entries = self._hook("_load_hkex_manual_review_entries", self._load_hkex_manual_review_entries)()
        return {'status': 'success', 'path': str(path), 'total': len(entries), 'entries': entries[-max(1, min(int(limit), 1000)):]}

    async def append_hkex_manual_review_evidence(
        self, *, instrument_id: str, action: str, effective_date: Optional[Any] = None,
        reason: str = '', evidence_url: str = '', reviewed_by: str = '',
    ) -> Dict[str, Any]:
        """Append one operator-reviewed HKEX lifecycle evidence row."""
        from data_sources.hkex_instrument_master import hkex_instrument_id, normalize_hkex_code

        normalized_code = normalize_hkex_code(instrument_id)
        normalized_id = hkex_instrument_id(normalized_code)
        if not normalized_id:
            raise ValueError("instrument_id or stock code is required")
        aliases = {
            'delist': 'delisted', 'deactivate': 'delisted', 'inactive': 'delisted',
            'suspend': 'suspended', 'reactivate': 'active', 'activate': 'active',
        }
        normalized_action = str(action or '').strip().lower()
        normalized_action = aliases.get(normalized_action, normalized_action)
        if normalized_action not in {'active', 'suspended', 'delisted'}:
            raise ValueError("action must be one of active, suspended, delisted")

        effective_date_text = ''
        if effective_date:
            if isinstance(effective_date, (datetime, date)):
                effective_date_text = effective_date.date().isoformat() if isinstance(effective_date, datetime) else effective_date.isoformat()
            else:
                effective_date_text = str(effective_date).strip()[:10]
                try:
                    datetime.fromisoformat(effective_date_text)
                except ValueError as exc:
                    raise ValueError("effective_date must use YYYY-MM-DD format") from exc

        path = self._hook("_get_hkex_manual_review_path", self._get_hkex_manual_review_path)()
        path.parent.mkdir(parents=True, exist_ok=True)
        _, entries = self._hook("_load_hkex_manual_review_entries", self._load_hkex_manual_review_entries)()
        entry = {
            'instrument_id': normalized_id, 'code': normalized_code, 'action': normalized_action,
            'effective_date': effective_date_text, 'reason': str(reason or '').strip(),
            'evidence_url': str(evidence_url or '').strip(), 'reviewed_by': str(reviewed_by or '').strip(),
            'reviewed_at': get_shanghai_time().isoformat(),
        }
        entries.append(entry)
        tmp_path = path.with_suffix(path.suffix + '.tmp')
        tmp_path.write_text(json.dumps(entries, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
        tmp_path.replace(path)
        return {'status': 'success', 'path': str(path), 'entry': entry, 'total': len(entries)}

    async def _get_hkex_local_master_rows(self) -> List[Dict[str, Any]]:
        rows = await self.db_ops.execute_read_query(
            """
            SELECT instrument_id, symbol, name, exchange, type, status, is_active,
                   listed_date, delisted_date, source, source_symbol, currency,
                   market, industry, sector, trading_status, updated_at
            FROM instruments
            WHERE exchange = 'HKEX' AND type = 'stock'
            """
        )
        return await self._hook("_attach_hkex_local_expected_resume_dates", self._attach_hkex_local_expected_resume_dates)(rows)

    async def _attach_hkex_local_expected_resume_dates(self, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Restore dated product-cessation windows from last official metadata."""
        from data_sources.hkex_instrument_master import HKEX_PRODUCT_CESSATION_SOURCE, hkex_row_expected_resume_date

        missing_ids = [
            str(row.get('instrument_id')) for row in rows or []
            if str(row.get('source') or '') == HKEX_PRODUCT_CESSATION_SOURCE
            and row.get('trading_status') in (0, '0', False)
            and hkex_row_expected_resume_date(row) is None
            and row.get('instrument_id')
        ]
        if not missing_ids:
            return rows
        try:
            placeholders = ', '.join(f':resume_id_{i}' for i in range(len(missing_ids)))
            params = {f'resume_id_{i}': iid for i, iid in enumerate(missing_ids)}
            metadata_rows = await self.db_ops.execute_read_query(
                f"SELECT instrument_id, metadata_json FROM instrument_master_metadata WHERE instrument_id IN ({placeholders})",
                params,
            )
        except Exception:
            return rows
        dates_by_id: Dict[str, str] = {}
        for meta in metadata_rows or []:
            try:
                payload = json.loads(meta.get('metadata_json') or '{}')
            except (TypeError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            resume_date = hkex_row_expected_resume_date(payload)
            instrument_id = str(meta.get('instrument_id') or '')
            if instrument_id and resume_date is not None:
                dates_by_id[instrument_id] = resume_date.isoformat()
        for row in rows or []:
            instrument_id = str(row.get('instrument_id') or '')
            if instrument_id in dates_by_id and hkex_row_expected_resume_date(row) is None:
                row['expected_resume_date'] = dates_by_id[instrument_id]
        return rows

    async def _get_hkex_quote_availability_rows(self, *, stale_days: int = 14) -> List[Dict[str, Any]]:
        rows = await self.db_ops.execute_read_query(
            """
            SELECT i.instrument_id, MAX(q.time) AS last_quote
            FROM instruments i
            LEFT JOIN daily_quotes q ON q.instrument_id = i.instrument_id
            WHERE i.exchange = 'HKEX' AND i.type = 'stock'
            GROUP BY i.instrument_id
            """
        )
        cutoff = get_shanghai_time().date() - timedelta(days=stale_days)
        parse_updated_at = self._hook("_parse_master_updated_at", parse_master_updated_at)
        for row in rows:
            parsed_date = parse_updated_at(row.get('last_quote'))
            row['quote_stale'] = parsed_date is None or parsed_date.date() < cutoff
        return rows

    async def _scan_hkex_trading_status_announcements(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """Scan HKEXnews halt and eligibility headlines through the shared announcement service."""
        from research.announcements import AnnouncementQuery, AnnouncementScope
        from research.announcements.categories import HKEX_TRADING_ELIGIBILITY_CATEGORIES, HKEX_TRADING_STATUS_CATEGORIES
        from data_sources.hkex_instrument_master import build_hkex_trading_eligibility_snapshot, build_hkex_trading_status_snapshot

        lookback_months = max(1, int(config.get('trading_status_lookback_months', 8)))
        end_dt = get_shanghai_time().date()
        start_year, start_month = end_dt.year, end_dt.month - lookback_months
        while start_month <= 0:
            start_month += 12
            start_year -= 1
        start_dt = date(start_year, start_month, 1)
        builder = self.hooks.get("_build_official_announcement_acquisition_service")
        service = (
            builder(request_timeout_seconds=20.0, request_interval_seconds=0.15)
            if callable(builder)
            else build_official_announcement_acquisition_service(
                self.research_config, request_timeout_seconds=20.0, request_interval_seconds=0.15,
            )
        )
        records_by_id: Dict[str, Any] = {}
        scan_errors: List[str] = []
        stop_reasons: List[str] = []
        scan_complete = True
        scan_status = 'success'
        for category in HKEX_TRADING_STATUS_CATEGORIES + HKEX_TRADING_ELIGIBILITY_CATEGORIES:
            try:
                route_result = await asyncio.to_thread(
                    service.acquire,
                    AnnouncementQuery(
                        purpose_key="instrument_master_hkex_trading_status",
                        scope=AnnouncementScope(
                            exchange="HKEX", market="HKEX", category=category,
                            start_date=start_dt.isoformat(), end_date=end_dt.isoformat(),
                            page_size=100, max_pages=int(config.get('trading_status_scan_max_pages', 20)),
                        ),
                    ),
                )
            except Exception as exc:
                scan_complete = False
                scan_status = 'failed' if scan_status == 'success' and not records_by_id else 'degraded'
                scan_errors.append(f'{category}: {exc}')
                continue
            scan_result = getattr(route_result, "scan_result", None)
            if scan_result is None:
                scan_complete = False
                scan_status = 'degraded'
                scan_errors.append(f'{category}: missing scan_result')
                continue
            result_status = str(getattr(scan_result, 'status', '') or '')
            if result_status not in {'success', 'success_empty'}:
                scan_complete = False
                scan_status = 'failed' if result_status == 'failed' and scan_status == 'success' and not records_by_id else 'degraded'
            if not bool(getattr(scan_result, 'is_complete', True)):
                scan_complete = False
                if scan_status == 'success':
                    scan_status = 'degraded'
            stop_reason = str(getattr(scan_result, 'stop_reason', '') or '')
            if stop_reason and stop_reason != 'complete':
                stop_reasons.append(f'{category}:{stop_reason}')
            scan_errors.extend(getattr(scan_result, 'errors', ()) or ())
            for record in getattr(scan_result, "records", ()) or ():
                if getattr(record, "source_announcement_id", None):
                    records_by_id[record.source_announcement_id] = record
        if scan_errors and not records_by_id:
            scan_status = 'failed'
        elif scan_errors and scan_status == 'success':
            scan_status = 'degraded'
        records = records_by_id.values()
        return {
            'snapshots': [
                build_hkex_trading_eligibility_snapshot(records, as_of=end_dt),
                build_hkex_trading_status_snapshot(records, as_of=end_dt),
            ],
            'scan': {
                'status': scan_status,
                'is_complete': bool(scan_complete and scan_status in {'success', 'success_empty'}),
                'errors': scan_errors,
                'stop_reason': '; '.join(stop_reasons) if stop_reasons else ('complete' if scan_complete else 'incomplete'),
            },
        }

    @staticmethod
    def _unwrap_hkex_trading_status_scan(raw: Any) -> Tuple[List[Any], Dict[str, Any]]:
        """Accept the current scan report or legacy snapshot-list mocks."""
        if isinstance(raw, dict) and 'snapshots' in raw:
            snapshots = raw.get('snapshots') or []
            if not isinstance(snapshots, (list, tuple)):
                snapshots = [snapshots]
            scan = dict(raw.get('scan') or {})
            if 'is_complete' not in scan:
                scan['is_complete'] = str(scan.get('status') or '') in {'success', 'success_empty'}
            if 'status' not in scan:
                scan['status'] = 'success' if scan.get('is_complete') else 'degraded'
            return [item for item in snapshots if item is not None], scan
        if raw is None:
            return [], {'status': 'success', 'is_complete': True}
        if not isinstance(raw, (list, tuple)):
            raw = [raw]
        return [item for item in raw if item is not None], {'status': 'success', 'is_complete': True}

    async def _fetch_hkex_instrument_master_sources(self, config: Dict[str, Any], *, timeout_sec: Optional[float]) -> Dict[str, Any]:
        from data_sources.hkex_instrument_master import (
            HKEXManualReviewProvider, HKEXNewsStockListProvider, HKEXSecuritiesListProvider,
            HKEXSuspensionReportProvider, HKEXSupplementalAdapter, infer_prolonged_suspension_markets,
        )

        read_file = self._hook("_read_hkex_master_file", self._read_hkex_master_file)
        read_binary = self._hook("_read_hkex_master_binary_file", self._read_hkex_master_binary_file)
        scan_trading_status = self._hook("_scan_hkex_trading_status_announcements", self._scan_hkex_trading_status_announcements)
        result: Dict[str, Any] = {
            'snapshots': [], 'official_active_rows': [], 'official_delisted_rows': [],
            'supplemental_rows': [], 'suspension_rows': [], 'untradable_rows': [],
            'trading_status_scan': None, 'prolonged_suspension_markets': {},
            'warnings': [], 'errors': [],
        }
        effective_timeout = float(timeout_sec or config.get('timeout_sec') or 60)

        try:
            raw = read_file(config.get('official_securities_list_file'))
            provider = HKEXSecuritiesListProvider(source_url=config.get('official_securities_list_url') or '')
            if raw is not None:
                snapshot = provider.parse_csv(raw)
            elif config.get('official_securities_list_url'):
                snapshot = await asyncio.to_thread(provider.fetch_csv, timeout_sec=effective_timeout)
            else:
                snapshot = None
                result['warnings'].append('HKEX official securities-list source not configured')
            if snapshot is not None:
                result['snapshots'].append(snapshot)
                result['official_active_rows'].extend(snapshot.rows)
        except Exception as exc:
            result['errors'].append(f"HKEX official securities-list fetch/parse failed: {exc}")

        for file_key, url_key, lifecycle, target_key, err_label in (
            ('hkexnews_active_list_file', 'hkexnews_active_list_url', 'active', 'official_active_rows', 'active-list'),
            ('hkexnews_delisted_list_file', 'hkexnews_delisted_list_url', 'delisted', 'official_delisted_rows', 'delisted-list'),
        ):
            try:
                raw = read_file(config.get(file_key))
                provider = HKEXNewsStockListProvider(source_url=config.get(url_key) or '')
                if raw is not None:
                    snapshot = provider.parse_html(raw, lifecycle_status=lifecycle)
                elif config.get(url_key):
                    snapshot = await asyncio.to_thread(provider.fetch_html, lifecycle_status=lifecycle, timeout_sec=effective_timeout)
                else:
                    snapshot = None
                if snapshot is not None:
                    result['snapshots'].append(snapshot)
                    result[target_key].extend(snapshot.rows)
            except Exception as exc:
                result['errors'].append(f"HKEXnews {err_label} fetch/parse failed: {exc}")

        try:
            raw = read_file(config.get('manual_review_file'))
            if raw is not None:
                snapshot = HKEXManualReviewProvider(source_url=config.get('manual_review_file') or 'manual_review_file').parse(raw)
                result['snapshots'].append(snapshot)
                for row in snapshot.rows:
                    status = str(row.get('status') or '').lower()
                    if status == 'delisted':
                        result['official_delisted_rows'].append(row)
                    elif status == 'suspended':
                        result['suspension_rows'].append(row)
                        result['official_active_rows'].append(row)
                    elif status == 'active':
                        result['official_active_rows'].append(row)
        except Exception as exc:
            result['errors'].append(f"HKEX manual review evidence parse failed: {exc}")

        for file_key, url_key, market in (
            ('hkexnews_suspension_main_board_file', 'hkexnews_suspension_main_board_url', 'Main Board'),
            ('hkexnews_suspension_gem_file', 'hkexnews_suspension_gem_url', 'GEM'),
        ):
            if not (config.get(file_key) or config.get(url_key)):
                result['prolonged_suspension_markets'][market] = {'status': 'not_configured', 'row_count': 0}
                continue
            try:
                provider = HKEXSuspensionReportProvider(
                    source_url=config.get(url_key) or config.get(file_key) or '',
                    market=market, profile_name=str(config.get('pdf_profile') or '').strip() or None,
                )
                raw_pdf = read_binary(config.get(file_key))
                if raw_pdf is not None:
                    snapshot = provider.parse_pdf(raw_pdf)
                elif config.get(url_key):
                    snapshot = await asyncio.to_thread(provider.fetch_pdf, timeout_sec=effective_timeout)
                else:
                    snapshot = None
                if snapshot is None:
                    result['prolonged_suspension_markets'][market] = {'status': 'not_configured', 'row_count': 0}
                    continue
                result['snapshots'].append(snapshot)
                ledger = infer_prolonged_suspension_markets([snapshot])
                result['prolonged_suspension_markets'].update(ledger)
                if snapshot.rows:
                    result['suspension_rows'].extend(snapshot.rows)
                    result['official_active_rows'].extend(snapshot.rows)
                if ledger.get(market, {}).get('status') == 'incomplete':
                    result['warnings'].append(f"HKEX suspension report contains unverified pages ({market}); treating absence of a stock as inconclusive")
                elif not snapshot.rows:
                    result['warnings'].append(f"HKEX suspension report parsed 0 rows ({market}); treating source as unavailable")
            except Exception as exc:
                result['prolonged_suspension_markets'][market] = {'status': 'failed', 'row_count': 0}
                result['warnings'].append(f"HKEX suspension report fetch/parse failed ({market}): {exc}")

        if config.get('trading_status_announcement_scan_enabled', True):
            try:
                from data_sources.hkex_instrument_master import HKEX_TRADING_HALT_SOURCE

                raw_scan = await scan_trading_status(config)
                snapshots, scan_report = self._unwrap_hkex_trading_status_scan(raw_scan)
                result['trading_status_scan'] = scan_report
                if not scan_report.get('is_complete') or scan_report.get('status') not in {'success', 'success_empty'}:
                    result['warnings'].append("HKEXnews trading-status announcement scan is incomplete; keeping existing untradable trading_status")
                for snapshot in snapshots:
                    if snapshot is None:
                        continue
                    result['snapshots'].append(snapshot)
                    result['official_active_rows'].extend(snapshot.rows)
                    if getattr(snapshot, 'source', None) == HKEX_TRADING_HALT_SOURCE:
                        result['suspension_rows'].extend(r for r in snapshot.rows if str(r.get('status') or '').lower() == 'suspended')
                    else:
                        result['untradable_rows'].extend(snapshot.rows)
            except Exception as exc:
                result['warnings'].append(f"HKEXnews trading-status announcement scan failed: {exc}")
                result['trading_status_scan'] = {'status': 'failed', 'is_complete': False, 'errors': [str(exc)], 'stop_reason': 'request_failed'}
        else:
            result['trading_status_scan'] = {'status': 'disabled', 'is_complete': False, 'errors': [], 'stop_reason': 'scan_disabled'}

        for file_key, parser, label in (
            ('akshare_spot_file', HKEXSupplementalAdapter.parse_akshare_spot_csv, 'AkShare'),
            ('eastmoney_profile_file', HKEXSupplementalAdapter.parse_eastmoney_profile_csv, 'Eastmoney'),
        ):
            try:
                raw = read_file(config.get(file_key))
                if raw is not None:
                    snapshot = parser(raw)
                    result['snapshots'].append(snapshot)
                    result['supplemental_rows'].extend(snapshot.rows)
            except Exception as exc:
                result['warnings'].append(f"{label} HKEX supplemental fixture parse failed: {exc}")

        if config.get('fetch_supplemental_live'):
            try:
                source_factory = await self._ensure_source_factory()
                live_rows = await source_factory.get_instrument_list('HKEX', force_refresh=True, instrument_types=['stock'])
                for row in live_rows or []:
                    item = dict(row)
                    item['lifecycle_authoritative'] = False
                    item['source'] = item.get('source') or 'hkex_supplemental_live'
                    result['supplemental_rows'].append(item)
            except Exception as exc:
                result['warnings'].append(f"HKEX supplemental live fetch failed: {exc}")
        return result

    def _merge_hkex_official_active_rows(self, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        from data_sources.hkex_instrument_master import HKEX_LISTING_ACTIVE_SOURCES, overlay_hkex_lifecycle_fields

        preserve_from_primary = {
            'product_type', 'research_scope', 'is_research_equity', 'currency',
            'category', 'sub_category', 'isin', 'canonical_instrument_id',
            'is_canonical', 'counter_currency',
        }
        merged: Dict[str, Dict[str, Any]] = {}
        for row in rows or []:
            instrument_id = row.get('instrument_id')
            if not instrument_id:
                continue
            existing = merged.get(instrument_id, {})
            existing_source, incoming_source = existing.get('source'), row.get('source')
            combined = overlay_hkex_lifecycle_fields(existing, row, as_of=get_shanghai_time().date())
            combined['listing_source_present'] = bool(
                existing.get('listing_source_present')
                or existing_source in HKEX_LISTING_ACTIVE_SOURCES
                or incoming_source in HKEX_LISTING_ACTIVE_SOURCES
            )
            if existing_source == 'hkex_securities_list' and incoming_source == 'hkexnews_active_list':
                for key in preserve_from_primary:
                    if existing.get(key) not in (None, ''):
                        combined[key] = existing[key]
            merged[instrument_id] = combined
        return list(merged.values())

    def _build_hkex_metadata_rows(
        self, *, rows: List[Dict[str, Any]], snapshots: List[Any], local_rows: Optional[List[Dict[str, Any]]] = None,
    ) -> List[Dict[str, Any]]:
        from data_sources.hkex_instrument_master import build_dual_counter_map, hkex_row_expected_resume_date

        snapshot_by_source = {s.source: s for s in snapshots or [] if getattr(s, 'source', None)}
        local_by_id = {r.get('instrument_id'): r for r in (local_rows or []) if r.get('instrument_id')}
        dual_map = build_dual_counter_map(rows)
        metadata_rows: List[Dict[str, Any]] = []
        for row in rows or []:
            instrument_id = row.get('instrument_id')
            if not instrument_id:
                continue
            item = dict(row)
            item.update(dual_map.get(instrument_id) or {'canonical_instrument_id': instrument_id, 'is_canonical': True, 'counter_currency': row.get('currency')})
            if hkex_row_expected_resume_date(item) is None:
                local_resume = hkex_row_expected_resume_date(local_by_id.get(instrument_id))
                if local_resume is not None:
                    item['expected_resume_date'] = local_resume.isoformat()
            snapshot = snapshot_by_source.get(row.get('source'))
            if snapshot is not None:
                item['raw_snapshot_hash'] = snapshot.raw_snapshot_hash
                item['parser_version'] = snapshot.parser_version
                item['source_url'] = snapshot.source_url
            metadata_rows.append(item)
        return metadata_rows

    def _filter_hkex_safe_write_rows(
        self, rows: List[Dict[str, Any]], *, config: Dict[str, Any], metadata_rows: List[Dict[str, Any]],
        local_rows: Optional[List[Dict[str, Any]]] = None, preserve_untradable: bool = False,
    ) -> List[Dict[str, Any]]:
        from data_sources.hkex_instrument_master import (
            HKEX_PRODUCT_CESSATION_SOURCE, is_hkex_sticky_untradable_local, prolonged_suspension_market_from_row,
        )

        metadata_by_id = {r.get('instrument_id'): r for r in metadata_rows if r.get('instrument_id')}
        local_by_id = {r.get('instrument_id'): r for r in (local_rows or []) if r.get('instrument_id')}
        allowed_product_types = set(config.get('allowed_product_types') or ['ordinary_equity', 'reit', 'etf'])
        valid_fields = {
            'instrument_id', 'symbol', 'name', 'exchange', 'type', 'currency',
            'listed_date', 'delisted_date', 'issue_date', 'industry', 'sector',
            'market', 'status', 'is_active', 'is_st', 'trading_status', 'source',
            'source_symbol', 'lot_size', 'tick_size',
        }
        safe_rows: List[Dict[str, Any]] = []
        for row in rows or []:
            instrument_id = row.get('instrument_id')
            meta = metadata_by_id.get(instrument_id, {})
            if (meta.get('product_type') or row.get('product_type')) not in allowed_product_types:
                continue
            if meta.get('is_canonical') is False:
                continue
            is_official_suspended = str(row.get('status') or 'active').lower() == 'suspended'
            local = local_by_id.get(instrument_id) or {}
            trading_status = 0 if is_official_suspended or row.get('trading_status') in (0, '0', False) or (preserve_untradable and local.get('trading_status') in (0, '0', False)) else 1
            item = {
                'instrument_id': instrument_id, 'symbol': row.get('symbol'),
                'name': row.get('name') or instrument_id, 'exchange': 'HKEX', 'type': 'stock',
                'currency': row.get('currency') or meta.get('counter_currency') or 'HKD',
                'status': 'suspended' if is_official_suspended else 'active', 'is_active': True,
                'trading_status': trading_status,
                'source': row.get('source') or 'hkex_securities_list',
                'source_symbol': row.get('source_symbol') or row.get('symbol'),
            }
            if is_hkex_sticky_untradable_local(local, official=row, as_of=get_shanghai_time().date()):
                item['trading_status'] = 0
                item['source'] = HKEX_PRODUCT_CESSATION_SOURCE
            market = prolonged_suspension_market_from_row(row)
            if market:
                item['market'] = market
            for key in ('listed_date', 'lot_size', 'tick_size'):
                if row.get(key) is not None and (key != 'listed_date' or row.get(key)):
                    item[key] = row.get(key)
            safe_rows.append({k: v for k, v in item.items() if k in valid_fields})
        return safe_rows

    async def sync_hkex_instrument_master(self, *, mode: Optional[str] = None, timeout_sec: Optional[int] = None) -> Dict[str, Any]:
        """Refresh/audit HKEX stock master data using HKEX-specific source authority."""
        from data_sources.hkex_instrument_master import (
            HKEXLifecyclePolicy, HKEXSourceEvidencePolicy, build_quote_availability_diagnostics,
            hkex_official_row_is_untradable, hkex_source_usage_key,
            prolonged_suspension_market_from_row, should_write_hkex_reactivation,
        )

        config = self._hook("_get_hkex_instrument_master_sync_config", self._get_hkex_instrument_master_sync_config)()
        get_snapshot = self._hook("_get_instrument_master_snapshot", self._default_get_instrument_master_snapshot)
        get_local_rows = self._hook("_get_hkex_local_master_rows", self._get_hkex_local_master_rows)
        get_quote_rows = self._hook("_get_hkex_quote_availability_rows", self._get_hkex_quote_availability_rows)
        fetch_sources = self._hook("_fetch_hkex_instrument_master_sources", self._fetch_hkex_instrument_master_sources)
        merge_active_rows = self._hook("_merge_hkex_official_active_rows", self._merge_hkex_official_active_rows)
        build_metadata_rows = self._hook("_build_hkex_metadata_rows", self._build_hkex_metadata_rows)
        filter_safe_write_rows = self._hook("_filter_hkex_safe_write_rows", self._filter_hkex_safe_write_rows)

        started_at = get_shanghai_time()
        selected_mode = (mode or config.get('mode') or 'audit_only').strip().lower()
        if selected_mode not in {'audit_only', 'safe_write', 'lifecycle_write'}:
            selected_mode = 'audit_only'

        result: Dict[str, Any] = {
            'status': 'success', 'started_at': started_at.isoformat(), 'finished_at': None, 'elapsed_sec': 0.0,
            'mode': selected_mode,
            'source_priority': [
                'hkex_securities_list', 'hkexnews_active_list', 'hkexnews_delisted_list',
                'akshare_eastmoney_diagnostics_only', 'yfinance_local_quote_diagnostics_only',
            ],
            'exchanges': {},
            'summary': {
                'exchanges': ['HKEX'], 'added_instruments': 0, 'deactivated_instruments': 0,
                'suspended_instruments': 0, 'reactivated_instruments': 0,
                'active_count': 0, 'review_required': 0,
            },
            'warnings': [], 'errors': [],
        }

        if not config.get('enabled', False):
            result.update({'status': 'skipped', 'reason': 'hkex_instrument_master_sync_disabled', 'finished_at': get_shanghai_time().isoformat()})
            result['elapsed_sec'] = round((get_shanghai_time() - started_at).total_seconds(), 3)
            return result

        before = await get_snapshot('HKEX')
        local_rows = await get_local_rows()
        quote_rows = await get_quote_rows(stale_days=int(config.get('quote_stale_days', 14)))
        source_bundle = await fetch_sources(config, timeout_sec=timeout_sec if timeout_sec is not None else config.get('timeout_sec'))
        official_active_rows = merge_active_rows(source_bundle.get('official_active_rows') or [])
        official_delisted_rows = source_bundle.get('official_delisted_rows') or []
        metadata_rows = build_metadata_rows(rows=official_active_rows, snapshots=source_bundle.get('snapshots') or [], local_rows=local_rows)
        decisions = HKEXLifecyclePolicy.build_decisions(
            local_rows=local_rows, official_active_rows=official_active_rows,
            official_delisted_rows=official_delisted_rows, supplemental_rows=source_bundle.get('supplemental_rows') or [],
        )
        source_evidence_policy = HKEXSourceEvidencePolicy.assess(
            snapshots=source_bundle.get('snapshots') or [], errors=source_bundle.get('errors') or [],
            official_active_rows=official_active_rows, official_delisted_rows=official_delisted_rows,
            trading_status_scan=source_bundle.get('trading_status_scan'),
            prolonged_suspension_markets=source_bundle.get('prolonged_suspension_markets'),
        )
        quote_diagnostics = build_quote_availability_diagnostics(local_rows=quote_rows, yfinance_rows=[])
        safe_write_preview_rows = filter_safe_write_rows(
            decisions.get('insert_candidates', []) + decisions.get('metadata_update_candidates', []),
            config=config, metadata_rows=metadata_rows, local_rows=local_rows,
            preserve_untradable=not source_evidence_policy.get('untradable_restore_allowed', False),
        )
        allowed_lifecycle_ids = {
            row.get('instrument_id') for row in filter_safe_write_rows(official_active_rows, config=config, metadata_rows=metadata_rows)
            if row.get('instrument_id')
        }
        allowed_reactivation_count = sum(1 for item in decisions.get('reactivation_candidates', []) if should_write_hkex_reactivation(item, source_evidence_policy, allowed_lifecycle_ids))
        allowed_suspension_count = sum(1 for item in decisions.get('suspension_candidates', []) if item.get('instrument_id') in allowed_lifecycle_ids)

        result['warnings'].extend(source_bundle.get('warnings') or [])
        result['errors'].extend(source_bundle.get('errors') or [])
        if not official_active_rows:
            result['warnings'].append('HKEX official active source returned no rows; active/safe-write/reactivation disabled')
        if source_evidence_policy.get('active_fallback_used'):
            result['warnings'].append('HKEX primary securities-list source unavailable; using HKEXnews active fallback for audit only')
        result['status'] = 'error' if result['errors'] else ('warning' if result['warnings'] else 'success')

        metadata_saved = review_saved = written_rows = excluded_count = delisted_count = suspended_count = reactivated_count = 0
        if selected_mode in {'safe_write', 'lifecycle_write'} and source_evidence_policy.get('safe_write_allowed') and official_active_rows:
            if safe_write_preview_rows:
                saved = await self.db_ops.save_instruments_batch(safe_write_preview_rows)
                written_rows = len(safe_write_preview_rows) if saved else 0
            if hasattr(self.db_ops, 'save_instrument_master_metadata_batch'):
                metadata_saved = await self.db_ops.save_instrument_master_metadata_batch(metadata_rows)
            if hasattr(self.db_ops, 'mark_instruments_excluded'):
                from data_sources.hkex_instrument_master import hkex_local_ids_outside_research_scope
                excluded_ids = [r.get('instrument_id') for r in metadata_rows if r.get('instrument_id') and r.get('research_scope') == 'exclude']
                excluded_ids.extend(hkex_local_ids_outside_research_scope(local_rows))
                excluded_count = await self.db_ops.mark_instruments_excluded(excluded_ids, source='hkex_product_scope_exclusion')

        if config.get('write_review_discrepancies', True) and selected_mode in {'safe_write', 'lifecycle_write'} and hasattr(self.db_ops, 'save_instrument_master_discrepancies'):
            review_saved = await self.db_ops.save_instrument_master_discrepancies(
                decisions.get('review_required', []), exchange='HKEX', run_id=started_at.strftime('hkex_master_%Y%m%d_%H%M%S'),
            )

        if selected_mode == 'lifecycle_write':
            if source_evidence_policy.get('delisting_write_allowed'):
                for item in decisions.get('delisting_candidates', []):
                    official = item.get('official') or {}
                    if await self.db_ops.mark_instrument_delisted(item.get('instrument_id'), delisted_date=official.get('delisted_date'), source=official.get('source') or 'hkexnews_delisted_list'):
                        delisted_count += 1
            if official_active_rows:
                for item in decisions.get('reactivation_candidates', []):
                    if not should_write_hkex_reactivation(item, source_evidence_policy, allowed_lifecycle_ids) or not hasattr(self.db_ops, 'mark_instrument_active'):
                        continue
                    official = item.get('official') or {}
                    if await self.db_ops.mark_instrument_active(item.get('instrument_id'), source=official.get('source') or 'hkex_securities_list', listed_date=official.get('listed_date')):
                        reactivated_count += 1
                for item in decisions.get('suspension_candidates', []):
                    if not source_evidence_policy.get('suspension_write_allowed') or item.get('instrument_id') not in allowed_lifecycle_ids or not hasattr(self.db_ops, 'mark_instrument_suspended'):
                        continue
                    official = item.get('official') or {}
                    suspend_kwargs = {'source': official.get('source') or 'hkex_official_suspension'}
                    market = prolonged_suspension_market_from_row(official)
                    if market:
                        suspend_kwargs['market'] = market
                    if await self.db_ops.mark_instrument_suspended(item.get('instrument_id'), **suspend_kwargs):
                        suspended_count += 1
                if hasattr(self.db_ops, 'mark_instrument_untradable') and source_evidence_policy.get('trading_status_scan_complete', True):
                    for row in official_active_rows:
                        instrument_id = row.get('instrument_id')
                        if instrument_id in allowed_lifecycle_ids and str(row.get('status') or '').lower() == 'active' and hkex_official_row_is_untradable(row):
                            await self.db_ops.mark_instrument_untradable(instrument_id, source=row.get('source') or 'hkexnews_trading_arrangement')

        after = await get_snapshot('HKEX')
        source_usage: Dict[str, int] = {}
        for snapshot in source_bundle.get('snapshots') or []:
            usage_key = hkex_source_usage_key(snapshot)
            if usage_key:
                source_usage[usage_key] = snapshot.diagnostics.get('row_count', 0)
        result['exchanges']['HKEX'] = {
            'status': result['status'], 'mode': selected_mode,
            'before': {k: before[k] for k in ('total_count', 'active_count', 'inactive_count', 'status_counts', 'source_counts')},
            'after': {k: after[k] for k in ('total_count', 'active_count', 'inactive_count', 'status_counts', 'source_counts')},
            'source_usage': source_usage, 'source_evidence_policy': source_evidence_policy,
            'official_active_count': len(official_active_rows), 'official_delisted_count': len(official_delisted_rows),
            'trading_status_scan': source_bundle.get('trading_status_scan') or {},
            'official_suspension_count': len(source_bundle.get('suspension_rows') or []),
            'supplemental_count': len(source_bundle.get('supplemental_rows') or []),
            'decision_counts': decisions.get('counts', {}),
            'safe_write_preview_count': len(safe_write_preview_rows),
            'allowed_reactivation_count': allowed_reactivation_count,
            'allowed_suspension_count': allowed_suspension_count,
            'quote_availability': quote_diagnostics,
            'written_rows': written_rows, 'metadata_saved': metadata_saved,
            'excluded_count': excluded_count, 'review_discrepancies_saved': review_saved,
            'delisted_count': delisted_count, 'suspended_count': suspended_count,
            'reactivated_count': reactivated_count,
            'review_required_samples': decisions.get('review_required', [])[:20],
            'warnings': result['warnings'], 'errors': result['errors'],
        }
        result['summary'].update({
            'added_instruments': max(0, after['total_count'] - before['total_count']),
            'deactivated_instruments': delisted_count, 'suspended_instruments': suspended_count,
            'reactivated_instruments': reactivated_count, 'active_count': after['active_count'],
            'review_required': decisions.get('counts', {}).get('review_required', 0),
        })
        finished_at = get_shanghai_time()
        result['finished_at'] = finished_at.isoformat()
        result['elapsed_sec'] = round((finished_at - started_at).total_seconds(), 3)
        return result

    async def resolve_hkex_current_universe(
        self, *, governance: Optional[Dict[str, Any]] = None,
        ensure_governance: bool = True, allowed_product_types: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Resolve the shared HKEX current research universe after master governance."""
        if governance is None and ensure_governance:
            run_governance = self.hooks.get("run_master_governance_for_job")
            if not callable(run_governance):
                raise RuntimeError("HkexMasterService requires hooks['run_master_governance_for_job'] when ensure_governance=True and governance is None")
            governance = await run_governance(
                job_name='hkex_current_universe_resolver', exchanges=['HKEX'],
                instrument_types=['stock'], job_type='current',
            )
        instruments = await self.db_ops.get_active_instruments('HKEX', instrument_types=['stock'])
        allowed_types = set(
            allowed_product_types
            or self._hook("_get_hkex_instrument_master_sync_config", self._get_hkex_instrument_master_sync_config)().get(
                'allowed_product_types', ['ordinary_equity', 'reit', 'etf'],
            )
        )
        metadata_rows = await self.db_ops.execute_read_query(
            """
            SELECT instrument_id, product_type, research_scope,
                   canonical_instrument_id, is_canonical, counter_currency
            FROM instrument_master_metadata
            WHERE exchange = 'HKEX'
            """
        )
        metadata_by_id = {row.get('instrument_id'): row for row in metadata_rows or [] if row.get('instrument_id')}
        resolved: List[Dict[str, Any]] = []
        excluded_count = 0
        for instrument in instruments or []:
            item = dict(instrument)
            metadata = metadata_by_id.get(item.get('instrument_id'))
            if metadata:
                if metadata.get('product_type') not in allowed_types or metadata.get('is_canonical') not in (True, 1, '1'):
                    excluded_count += 1
                    continue
                item['hkex_master_metadata'] = metadata
            resolved.append(item)

        warnings: List[str] = []
        readiness = 'ready'
        governance_status = governance.get('status') if isinstance(governance, dict) else None
        if governance_status in {'warning', 'error', 'skipped'}:
            readiness = 'degraded'
            warnings.append(f"HKEX master governance status is {governance_status}")
        if not metadata_rows:
            readiness = 'degraded'
            warnings.append('HKEX product metadata unavailable; falling back to active instruments')
        return {
            'status': 'success', 'exchange': 'HKEX', 'readiness': readiness,
            'instruments': resolved, 'instrument_count': len(resolved),
            'excluded_count': excluded_count, 'governance': governance, 'warnings': warnings,
        }


__all__ = ["HkexMasterService"]
