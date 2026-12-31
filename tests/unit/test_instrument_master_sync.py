from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, Mock, call, mock_open, patch

import pytest

from data_manager import DataManager
from database.operations import DatabaseOperations
from data_sources.hkex_instrument_master import HKEXProviderSnapshot
from research.announcements import AnnouncementRecord, build_announcement_key


FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "hkex_instrument_master"


def _announcement_record(
    *,
    announcement_id: str,
    title: str,
    symbols: list[str],
    published_at: str,
) -> AnnouncementRecord:
    return AnnouncementRecord(
        source="cninfo",
        source_announcement_id=announcement_id,
        announcement_key=build_announcement_key("cninfo", announcement_id),
        title=title,
        published_at=published_at,
        exchange="BSE",
        market="BSE",
        symbols=tuple(symbols),
    )


def _build_config_manager() -> Mock:
    config = Mock()
    config.get_research_config.return_value = {}
    config.get_nested.side_effect = lambda key, default=None: {
        'telegram_config.enabled': False,
        'data_config': {
            'data_dir': 'data',
            'download_chunk_days': 7,
            'instrument_types': ['stock', 'index'],
            'instrument_master_sync': {
                'enabled': True,
                'run_before_daily_update': True,
                'skip_for_backfill': True,
                'continue_on_failure': True,
                'timeout_sec': 30,
                'freshness_threshold_hours': 48,
                'pytdx_validation_enabled': False,
                'exchanges': ['SSE', 'SZSE', 'BSE'],
            },
        },
    }.get(key, default)
    config.get.return_value = config.get_nested("data_config", {})
    config.get_settings.return_value.telegram.enabled = False
    return config


def _manager() -> DataManager:
    with patch('data_manager.config_manager', _build_config_manager()):
        return DataManager()


def _terminal_dependencies(manager):
    """Supply the official-terminal dependency for orchestration-only tests."""
    manager.db_ops.get_instrument_master_lineage_metadata = AsyncMock(return_value={})
    manager.db_ops.get_instrument_master_listing_date_reviews = AsyncMock(return_value={})
    manager.db_ops.load_a_share_delisting_state = AsyncMock(return_value={"plans": []})
    manager.db_ops.save_instrument_master_discrepancies = AsyncMock(
        side_effect=lambda rows, **kwargs: len(rows)
    )
    manager.source_factory = Mock()
    manager.source_factory.get_official_delisting_snapshot = AsyncMock(
        return_value={"rows": [], "complete": True, "errors": []}
    )
    manager.source_factory.get_last_instrument_list_diagnostics.return_value = {
        "selected_source_authority": "official", "official_current_list_complete": True,
    }
    manager._load_a_share_terminal_announcements = AsyncMock(
        return_value={"rows": [], "complete": True, "errors": []}
    )


@pytest.mark.asyncio
async def test_daily_update_master_governance_honors_force_refresh_job_names():
    manager = _manager()
    manager._get_instrument_master_force_refresh_job_names = Mock(
        return_value={'daily_data_update'}
    )
    manager.run_master_governance_for_job = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    target_date = date.today()

    result = await manager._maybe_sync_instrument_master_before_daily_update(
        ['SSE', 'SZSE'],
        target_date,
    )

    assert result['status'] == 'success'
    manager.run_master_governance_for_job.assert_awaited_once_with(
        job_name='daily_data_update',
        exchanges=['SSE', 'SZSE'],
        instrument_types=['stock', 'index'],
        job_type='current',
        target_date=target_date,
        force_refresh=True,
        include_pytdx_validation=False,
        continue_on_failure=True,
    )


def _hkex_sync_config(mode: str = "audit_only") -> dict:
    return {
        'enabled': True,
        'mode': mode,
        'timeout_sec': 30,
        'official_securities_list_file': str(FIXTURE_DIR / "hkex_securities_list.csv"),
        'hkexnews_active_list_file': str(FIXTURE_DIR / "hkexnews_active_list.html"),
        'hkexnews_delisted_list_file': str(FIXTURE_DIR / "hkexnews_delisted_list.html"),
        'hkexnews_suspension_main_board_file': '',
        'hkexnews_suspension_gem_file': '',
        'manual_review_file': '',
        'akshare_spot_file': str(FIXTURE_DIR / "akshare_hk_spot_em.csv"),
        'eastmoney_profile_file': str(FIXTURE_DIR / "eastmoney_hk_profile_rows.csv"),
        'write_review_discrepancies': True,
        'allowed_product_types': ['ordinary_equity', 'reit', 'etf'],
        'trading_status_announcement_scan_enabled': False,
    }


def _hkex_local_rows():
    return [
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'akshare',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
        {
            'instrument_id': '00907.HK',
            'symbol': '00907',
            'name': 'KAISER OPTICAL',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'akshare',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
        {
            'instrument_id': '09988.HK',
            'symbol': '09988',
            'name': 'ALIBABA GROUP-SW',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'auto_deactivated_zombie',
            'is_active': 0,
            'source': 'akshare',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
    ]


def _attach_hkex_mock_db(manager: DataManager, *, local_rows=None):
    rows = local_rows or _hkex_local_rows()

    async def execute_read_query(query, params=None):
        if 'MAX(q.time)' in query:
            return [
                {'instrument_id': row['instrument_id'], 'last_quote': '2026-06-02 00:00:00'}
                for row in rows
            ]
        return rows

    manager.db_ops = Mock()
    manager.db_ops.execute_read_query = AsyncMock(side_effect=execute_read_query)
    manager.db_ops.save_instruments_batch = AsyncMock(return_value=True)
    manager.db_ops.save_instrument_master_metadata_batch = AsyncMock(return_value=4)
    manager.db_ops.save_instrument_master_discrepancies = AsyncMock(return_value=1)
    manager.db_ops.mark_instrument_delisted = AsyncMock(return_value=True)
    manager.db_ops.mark_instrument_active = AsyncMock(return_value=True)
    manager.db_ops.mark_instrument_suspended = AsyncMock(return_value=True)
    manager.db_ops.mark_instrument_untradable = AsyncMock(return_value=True)
    manager.db_ops.mark_instruments_excluded = AsyncMock(return_value=0)
    return manager.db_ops


def test_filter_hkex_safe_write_uses_official_suspended_status_and_market():
    manager = _manager()
    rows = manager._filter_hkex_safe_write_rows(
        [
            {
                'instrument_id': '00362.HK',
                'symbol': '00362',
                'name': 'CHINA TIANRUI',
                'status': 'suspended',
                'trading_status': 0,
                'source': 'hkexnews_suspension_report',
                'market': 'Main Board',
                'product_type': 'ordinary_equity',
            }
        ],
        config=_hkex_sync_config(),
        metadata_rows=[
            {
                'instrument_id': '00362.HK',
                'product_type': 'ordinary_equity',
                'is_canonical': True,
            }
        ],
    )

    assert len(rows) == 1
    assert rows[0]['status'] == 'suspended'
    assert rows[0]['is_active'] is True
    assert rows[0]['trading_status'] == 0
    assert rows[0]['market'] == 'Main Board'
    assert rows[0]['source'] == 'hkexnews_suspension_report'


@pytest.mark.asyncio
async def test_hkex_source_usage_keeps_main_board_and_gem_separately():
    manager = _manager()
    _attach_hkex_mock_db(manager)
    manager._get_hkex_instrument_master_sync_config = Mock(
        return_value=_hkex_sync_config("audit_only")
    )
    manager._fetch_hkex_instrument_master_sources = AsyncMock(return_value={
        'snapshots': [
            HKEXProviderSnapshot(
                source='hkexnews_suspension_report',
                source_url='fixture://mb',
                parser_version='test',
                raw_snapshot_hash='mb',
                rows=[{
                    'instrument_id': '00005.HK',
                    'status': 'suspended',
                    'source': 'hkexnews_suspension_report',
                    'market': 'Main Board',
                }],
                diagnostics={'row_count': 12, 'market': 'Main Board'},
            ),
            HKEXProviderSnapshot(
                source='hkexnews_suspension_report',
                source_url='fixture://gem',
                parser_version='test',
                raw_snapshot_hash='gem',
                rows=[{
                    'instrument_id': '00823.HK',
                    'status': 'suspended',
                    'source': 'hkexnews_suspension_report',
                    'market': 'GEM',
                }],
                diagnostics={'row_count': 3, 'market': 'GEM'},
            ),
        ],
        'official_active_rows': [],
        'official_delisted_rows': [],
        'supplemental_rows': [],
        'suspension_rows': [],
        'untradable_rows': [],
        'warnings': [],
        'errors': [],
        'prolonged_suspension_markets': {
            'Main Board': {'status': 'success', 'row_count': 12},
            'GEM': {'status': 'success', 'row_count': 3},
        },
    })

    result = await manager.sync_hkex_instrument_master()

    assert result['exchanges']['HKEX']['source_usage'] == {
        'hkexnews_suspension_report:Main Board': 12,
        'hkexnews_suspension_report:GEM': 3,
    }


def test_hkex_active_merge_preserves_primary_product_classification():
    manager = _manager()

    merged = manager._merge_hkex_official_active_rows([
        {
            'instrument_id': '07200.HK',
            'symbol': '07200',
            'name': 'L&I PRODUCT',
            'source': 'hkex_securities_list',
            'product_type': 'leveraged_inverse_product',
            'research_scope': 'exclude',
            'currency': 'HKD',
        },
        {
            'instrument_id': '07200.HK',
            'symbol': '07200',
            'name': 'L&I PRODUCT',
            'source': 'hkexnews_active_list',
            'product_type': 'ordinary_equity',
            'research_scope': 'equity',
            'status': 'active',
        },
    ])

    assert merged[0]['product_type'] == 'leveraged_inverse_product'
    assert merged[0]['research_scope'] == 'exclude'
    assert merged[0]['status'] == 'active'


def test_hkex_active_merge_later_resumption_overrides_stale_suspension_report():
    manager = _manager()

    merged = manager._merge_hkex_official_active_rows([
        {
            'instrument_id': '01566.HK',
            'symbol': '01566',
            'name': 'CA CULTURAL',
            'source': 'hkexnews_active_list',
            'status': 'active',
            'trading_status': 1,
        },
        {
            'instrument_id': '01566.HK',
            'symbol': '01566',
            'name': 'CA Cultural Technology Group Limited',
            'source': 'hkexnews_suspension_report',
            'status': 'suspended',
            'trading_status': 0,
            'lifecycle_evidence_at': '2026-07-31',
        },
        {
            'instrument_id': '01566.HK',
            'symbol': '01566',
            'name': 'CA CULTURAL',
            'source': 'hkexnews_trading_resumption',
            'status': 'active',
            'trading_status': 1,
            'lifecycle_evidence_at': '2026-08-17T00:46:00+00:00',
        },
    ])

    assert merged[0]['status'] == 'active'
    assert merged[0]['trading_status'] == 1
    assert merged[0]['source'] == 'hkexnews_trading_resumption'


@pytest.mark.asyncio
async def test_hkex_manual_review_evidence_append_uses_configured_json_file(tmp_path):
    manager = _manager()
    review_file = tmp_path / "hkex_manual_review.json"
    cfg = _hkex_sync_config("audit_only")
    cfg['manual_review_file'] = str(review_file)
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)

    result = await manager.append_hkex_manual_review_evidence(
        instrument_id='8888',
        action='delist',
        effective_date='2026-05-30',
        reason='operator confirmed',
        evidence_url='https://www.hkexnews.hk/',
        reviewed_by='telegram:1',
    )
    listed = await manager.get_hkex_manual_review_evidence(limit=10)

    assert result['entry']['instrument_id'] == '08888.HK'
    assert result['entry']['action'] == 'delisted'
    assert listed['total'] == 1
    assert listed['entries'][0]['reviewed_by'] == 'telegram:1'


def test_akshare_fallback_cannot_reactivate_existing_delisted_without_delist_date():
    assert DatabaseOperations._should_preserve_protected_inactive_status('delisted', 'akshare', None)
    assert DatabaseOperations._should_preserve_protected_inactive_status('auto_deactivated_zombie', 'akshare', None)
    assert DatabaseOperations._should_preserve_protected_inactive_status('delisted', 'baostock', None)
    assert DatabaseOperations._should_preserve_protected_inactive_status('delisted', 'sse_official', None)
    assert not DatabaseOperations._should_preserve_protected_inactive_status('active', 'akshare', None)


def test_effective_delisted_date_clears_trading_status():
    record = Mock()
    record.delisted_date = date.today()
    record.is_active = True
    record.status = 'active'
    record.trading_status = 1

    DatabaseOperations._apply_delisted_status(record)

    assert record.is_active is False
    assert record.status == 'delisted'
    assert record.trading_status == 0


@pytest.mark.asyncio
async def test_sync_instrument_master_reports_added_and_deactivated_rows():
    manager = _manager()
    before_rows = [
        {'instrument_id': '600355.SH', 'status': 'active', 'is_active': 1, 'source': 'baostock', 'updated_at': '2026-05-20 20:00:00'},
        {'instrument_id': '600000.SH', 'status': 'active', 'is_active': 1, 'source': 'baostock', 'updated_at': '2026-05-20 20:00:00'},
    ]
    after_rows = [
        {'instrument_id': '600355.SH', 'status': 'delisted', 'is_active': 0, 'source': 'baostock', 'updated_at': '2026-05-21 20:00:00'},
        {'instrument_id': '600000.SH', 'status': 'active', 'is_active': 1, 'source': 'baostock', 'updated_at': '2026-05-21 20:00:00'},
        {'instrument_id': '688001.SH', 'status': 'active', 'is_active': 1, 'source': 'baostock', 'updated_at': '2026-05-21 20:00:00'},
    ]
    manager.db_ops = Mock()
    manager.db_ops.execute_read_query = AsyncMock(side_effect=[before_rows, after_rows])
    _terminal_dependencies(manager)
    manager.source_factory.get_last_instrument_list_diagnostics.return_value = {"selected_source_authority": "baostock_fallback", "official_current_list_complete": False}
    manager.source_factory.get_instrument_list = AsyncMock(return_value=[
        {'instrument_id': '600355.SH', 'source': 'baostock', 'delisted_date': '2026-04-15', 'status': 'delisted', 'is_active': False},
        {'instrument_id': '600000.SH', 'source': 'baostock', 'status': 'active', 'is_active': True},
        {'instrument_id': '688001.SH', 'source': 'baostock', 'status': 'active', 'is_active': True},
    ])

    result = await manager.sync_instrument_master(
        ['SSE'],
        include_pytdx_validation=False,
        freshness_threshold_hours=9999,
    )

    assert result['status'] == 'warning'
    assert result['exchanges']['SSE']['source_authority'] == 'baostock_fallback'
    assert result['summary']['added_instruments'] == 1
    assert result['summary']['deactivated_instruments'] == 1
    assert result['exchanges']['SSE']['added_samples'] == ['688001.SH']
    assert result['exchanges']['SSE']['deactivated_samples'] == ['600355.SH']
    manager.source_factory.get_instrument_list.assert_awaited_once_with(
        'SSE',
        force_refresh=True,
        instrument_types=['stock'],
        enrich_from_backup_sources=True,
    )


@pytest.mark.asyncio
async def test_sync_instrument_master_keeps_delisting_names_unconfirmed_without_evidence():
    manager = _manager()
    before_rows = [
        {
            'instrument_id': '600355.SH',
            'symbol': '600355',
            'name': '退市样本',
            'exchange': 'SSE',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'sse_official',
            'updated_at': '2026-07-07 20:00:00',
        },
        {
            'instrument_id': '600356.SH',
            'symbol': '600356',
            'name': '样本退',
            'exchange': 'SSE',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'sse_official',
            'updated_at': '2026-07-07 20:00:00',
        },
        {
            'instrument_id': '600357.SH',
            'symbol': '600357',
            'name': '普通样本',
            'exchange': 'SSE',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'sse_official',
            'updated_at': '2026-07-07 20:00:00',
        },
        {
            'instrument_id': '600000.SH',
            'symbol': '600000',
            'name': '浦发银行',
            'exchange': 'SSE',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'sse_official',
            'updated_at': '2026-07-07 20:00:00',
        },
    ]
    after_rows = list(before_rows)
    manager.db_ops = Mock()
    manager.db_ops.execute_read_query = AsyncMock(side_effect=[before_rows, after_rows])
    manager.db_ops.get_latest_quote_date = AsyncMock(return_value=datetime(2026, 7, 3))
    manager.db_ops.mark_instrument_delisted = AsyncMock(return_value=True)
    _terminal_dependencies(manager)
    manager.source_factory.get_instrument_list = AsyncMock(return_value=[
        {
            'instrument_id': '600000.SH',
            'symbol': '600000',
            'name': '浦发银行',
            'exchange': 'SSE',
            'type': 'stock',
            'currency': 'CNY',
            'status': 'active',
            'is_active': True,
            'source': 'sse_official',
            'source_authority': 'official',
        },
    ])

    result = await manager.sync_instrument_master(
        ['SSE'],
        include_pytdx_validation=False,
        freshness_threshold_hours=9999,
    )

    manager.db_ops.mark_instrument_delisted.assert_not_awaited()
    assert result['summary']['deactivated_instruments'] == 0
    assert result['exchanges']['SSE']['delisting_reconciliation']['unconfirmed_count'] == 3


@pytest.mark.asyncio
async def test_pytdx_validator_reports_discrepancies_without_master_write():
    manager = _manager()
    pytdx = Mock()
    pytdx.get_instrument_list = AsyncMock(return_value=[
        {'instrument_id': '600000.SH'},
        {'instrument_id': '600111.SH'},
    ])
    manager.source_factory = Mock()
    manager.source_factory._get_source_instance.return_value = pytdx
    manager.source_factory.get_instrument_list = AsyncMock()

    result = await manager._validate_instrument_master_with_pytdx(
        'SSE',
        {'600000.SH', '600355.SH'},
    )

    assert result['status'] == 'warning'
    assert result['missing_in_db_samples'] == ['600111.SH']
    assert result['missing_in_pytdx_samples'] == ['600355.SH']
    manager.source_factory.get_instrument_list.assert_not_called()


@pytest.mark.asyncio
async def test_pytdx_validator_lazy_activates_pytdx_when_not_cached():
    cfg = _build_config_manager()
    cfg.get.side_effect = cfg.get_nested.side_effect
    with patch('data_manager.config_manager', cfg):
        manager = DataManager()
    pytdx = Mock()
    pytdx.get_instrument_list = AsyncMock(return_value=[
        {'instrument_id': '600000.SH'},
    ])
    manager.source_factory = Mock()
    manager.source_factory._get_source_instance.return_value = None
    manager.source_factory.ensure_source_ready = AsyncMock(return_value=pytdx)
    manager.source_factory.get_instrument_list = AsyncMock()

    result = await manager._validate_instrument_master_with_pytdx(
        'SSE',
        {'600000.SH'},
    )

    assert result['status'] == 'success'
    assert result['count'] == 1
    manager.source_factory.ensure_source_ready.assert_awaited_once_with('pytdx', region='a_stock')
    manager.source_factory.get_instrument_list.assert_not_called()


@pytest.mark.asyncio
async def test_daily_update_skips_master_sync_for_historical_backfill():
    manager = _manager()
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[])
    manager.source_factory = Mock()
    manager.sync_instrument_master = AsyncMock()

    with patch('builtins.open', mock_open()), patch('os.makedirs'):
        result = await manager.update_daily_data(
            exchanges=['SSE'],
            target_date=date(2026, 5, 1),
            progress_log_every=0,
            progress_log_interval_sec=0,
            instrument_types=['stock'],
        )

    assert result['instrument_master_sync']['status'] == 'skipped'
    assert result['instrument_master_sync']['reason'] == 'historical_backfill_current_master_sync_skipped'
    manager.sync_instrument_master.assert_not_awaited()
    manager.db_ops.get_active_instruments.assert_awaited_once_with(
        'SSE',
        instrument_types=['stock'],
        tradable_only=True,
    )


@pytest.mark.asyncio
async def test_daily_update_runs_master_sync_before_active_instrument_read():
    manager = _manager()
    events = []

    async def sync_master(*args, **kwargs):
        events.append('sync')
        return {'status': 'success', 'summary': {}, 'exchanges': {}, 'warnings': [], 'errors': []}

    async def get_active(*args, **kwargs):
        events.append('get_active')
        return []

    manager.sync_instrument_master = AsyncMock(side_effect=sync_master)
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(side_effect=get_active)
    manager.source_factory = Mock()

    with patch('builtins.open', mock_open()), patch('os.makedirs'):
        result = await manager.update_daily_data(
            exchanges=['SSE'],
            target_date=date.today(),
            progress_log_every=0,
            progress_log_interval_sec=0,
            instrument_types=['stock'],
        )

    assert events[:2] == ['sync', 'get_active']
    assert result['instrument_master_sync']['status'] == 'success'
    manager.sync_instrument_master.assert_awaited_once()


@pytest.mark.asyncio
async def test_governance_reuses_fresh_master_without_sync():
    manager = _manager()
    recent_ts = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    manager.db_ops = Mock()
    manager.db_ops.execute_read_query = AsyncMock(return_value=[
        {
            'instrument_id': '600000.SH',
            'status': 'active',
            'is_active': 1,
            'source': 'baostock',
            'updated_at': recent_ts,
        }
    ])
    from utils.date_utils import get_shanghai_time
    manager.db_ops.load_a_share_delisting_state = AsyncMock(return_value={
        'plans': [], 'has_baseline': True, 'verifications': {'SSE': {
            'verified_at': get_shanghai_time().isoformat(), 'status': 'success',
            'warnings': [], 'summary': {},
        }},
    })
    manager.sync_instrument_master = AsyncMock()

    result = await manager.ensure_instrument_master_fresh(
        ['SSE'],
        job_name='financial_summary_shadow_sync',
    )

    assert result['status'] == 'fresh'
    assert result['action'] == 'reused_fresh_master'
    assert result['summary']['active_count'] == 1
    manager.sync_instrument_master.assert_not_awaited()


@pytest.mark.asyncio
async def test_governance_forced_refresh_uses_existing_master_sync():
    manager = _manager()
    recent_ts = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    manager.db_ops = Mock()
    manager.db_ops.execute_read_query = AsyncMock(return_value=[
        {
            'instrument_id': '600000.SH',
            'status': 'active',
            'is_active': 1,
            'source': 'baostock',
            'updated_at': recent_ts,
        }
    ])
    manager.sync_instrument_master = AsyncMock(return_value={
        'status': 'success',
        'summary': {'added_instruments': 0, 'deactivated_instruments': 0, 'active_count': 1},
        'exchanges': {},
        'warnings': [],
        'errors': [],
    })

    result = await manager.ensure_instrument_master_fresh(
        ['SSE'],
        job_name='daily_data_update',
        force_refresh=True,
    )

    assert result['action'] == 'synced'
    manager.sync_instrument_master.assert_awaited_once_with(
        ['SSE'],
        include_pytdx_validation=False,
        timeout_sec=30,
        freshness_threshold_hours=48,
    )


@pytest.mark.asyncio
async def test_governance_skips_unsupported_market():
    manager = _manager()
    manager.sync_instrument_master = AsyncMock()

    result = await manager.ensure_instrument_master_fresh(
        ['HKEX'],
        job_name='industry_shadow_sync',
    )

    assert result['status'] == 'skipped'
    assert result['reason'] == 'no_supported_exchange_in_update_scope'
    assert result['unsupported_exchanges'] == ['HKEX']
    manager.sync_instrument_master.assert_not_awaited()


@pytest.mark.asyncio
async def test_default_governance_keeps_hkex_disabled_until_policy_enabled():
    manager = _manager()
    manager.sync_instrument_master = AsyncMock()
    manager.sync_hkex_instrument_master = AsyncMock()

    result = await manager.ensure_instrument_master_fresh(
        ['HKEX'],
        job_name='hk_daily_data_update',
    )

    assert result['status'] == 'skipped'
    assert result['reason'] == 'no_supported_exchange_in_update_scope'
    assert result['unsupported_exchanges'] == ['HKEX']
    manager.sync_instrument_master.assert_not_awaited()
    manager.sync_hkex_instrument_master.assert_not_awaited()


@pytest.mark.asyncio
async def test_hkex_sync_audit_only_reports_without_mutating_lifecycle_or_metadata():
    manager = _manager()
    _attach_hkex_mock_db(manager)
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=_hkex_sync_config("audit_only"))

    result = await manager.sync_hkex_instrument_master()

    assert result['status'] == 'success'
    assert result['mode'] == 'audit_only'
    assert result['exchanges']['HKEX']['official_active_count'] == 8
    assert result['exchanges']['HKEX']['official_delisted_count'] == 2
    assert result['exchanges']['HKEX']['decision_counts']['reactivation_candidates'] >= 1
    manager.db_ops.save_instruments_batch.assert_not_awaited()
    manager.db_ops.save_instrument_master_metadata_batch.assert_not_awaited()
    manager.db_ops.save_instrument_master_discrepancies.assert_not_awaited()
    manager.db_ops.mark_instrument_delisted.assert_not_awaited()
    manager.db_ops.mark_instrument_active.assert_not_awaited()
    manager.db_ops.mark_instrument_suspended.assert_not_awaited()


@pytest.mark.asyncio
async def test_hkex_sync_safe_write_inserts_official_in_scope_without_lifecycle_mutation():
    manager = _manager()
    _attach_hkex_mock_db(manager)
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=_hkex_sync_config("safe_write"))

    result = await manager.sync_hkex_instrument_master()

    assert result['mode'] == 'safe_write'
    assert result['exchanges']['HKEX']['written_rows'] > 0
    written_rows = manager.db_ops.save_instruments_batch.await_args.args[0]
    written_ids = {row['instrument_id'] for row in written_rows}
    assert '11000.HK' not in written_ids
    assert '22000.HK' not in written_ids
    assert '89988.HK' not in written_ids
    assert '02800.HK' in written_ids
    manager.db_ops.save_instrument_master_metadata_batch.assert_awaited_once()
    manager.db_ops.save_instrument_master_discrepancies.assert_awaited_once()
    manager.db_ops.mark_instrument_delisted.assert_not_awaited()
    manager.db_ops.mark_instrument_active.assert_not_awaited()
    manager.db_ops.mark_instrument_suspended.assert_not_awaited()


@pytest.mark.asyncio
async def test_hkex_sync_lifecycle_write_requires_official_evidence_for_status_changes():
    manager = _manager()
    _attach_hkex_mock_db(manager)
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=_hkex_sync_config("lifecycle_write"))

    result = await manager.sync_hkex_instrument_master()

    assert result['mode'] == 'lifecycle_write'
    assert result['summary']['deactivated_instruments'] == 1
    assert result['summary']['reactivated_instruments'] == 1
    manager.db_ops.mark_instrument_delisted.assert_awaited_once()
    assert manager.db_ops.mark_instrument_delisted.await_args.args[0] == '00907.HK'
    assert manager.db_ops.mark_instrument_delisted.await_args.kwargs['delisted_date'] == '2026-05-24'
    manager.db_ops.mark_instrument_active.assert_awaited_once()
    assert manager.db_ops.mark_instrument_active.await_args.args[0] == '09988.HK'
    manager.db_ops.mark_instrument_suspended.assert_not_awaited()


@pytest.mark.asyncio
async def test_hkex_lifecycle_write_does_not_fallback_delisted_date_to_sync_date():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'akshare',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
        {
            'instrument_id': '08888.HK',
            'symbol': '08888',
            'name': 'NO DATE DELIST',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'akshare',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
    ])
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=_hkex_sync_config("lifecycle_write"))
    active_row = {
        'instrument_id': '00005.HK',
        'symbol': '00005',
        'name': 'HSBC HOLDINGS',
        'exchange': 'HKEX',
        'type': 'stock',
        'status': 'active',
        'is_active': True,
        'trading_status': 1,
        'source': 'hkex_securities_list',
        'product_type': 'ordinary_equity',
        'research_scope': 'equity',
    }
    delisted_row = {
        'instrument_id': '08888.HK',
        'symbol': '08888',
        'name': 'NO DATE DELIST',
        'exchange': 'HKEX',
        'type': 'stock',
        'status': 'delisted',
        'is_active': False,
        'trading_status': 0,
        'source': 'hkexnews_delisted_list',
        'delisted_date': None,
    }
    manager._fetch_hkex_instrument_master_sources = AsyncMock(return_value={
        'snapshots': [
            HKEXProviderSnapshot(
                source='hkex_securities_list',
                source_url='fixture://active',
                parser_version='test',
                raw_snapshot_hash='active_hash',
                rows=[active_row],
            ),
            HKEXProviderSnapshot(
                source='hkexnews_delisted_list',
                source_url='fixture://delisted',
                parser_version='test',
                raw_snapshot_hash='delisted_hash',
                rows=[delisted_row],
            ),
        ],
        'official_active_rows': [active_row],
        'official_delisted_rows': [delisted_row],
        'supplemental_rows': [],
        'suspension_rows': [],
        'warnings': [],
        'errors': [],
    })

    result = await manager.sync_hkex_instrument_master()

    assert result['summary']['deactivated_instruments'] == 1
    manager.db_ops.mark_instrument_delisted.assert_awaited_once()
    assert manager.db_ops.mark_instrument_delisted.await_args.args[0] == '08888.HK'
    assert manager.db_ops.mark_instrument_delisted.await_args.kwargs['delisted_date'] is None


@pytest.mark.asyncio
async def test_hkex_sync_manual_review_evidence_confirms_local_review_delisting(tmp_path):
    manual_file = tmp_path / "hkex_manual_review.json"
    manual_file.write_text(
        """
        [
          {
            "instrument_id": "08888.HK",
            "action": "delisted",
            "effective_date": "2026-05-30",
            "reason": "operator confirmed from official notice"
          }
        ]
        """,
        encoding="utf-8",
    )
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '08888.HK',
            'symbol': '08888',
            'name': 'SANDMARTIN INTL',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'akshare',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['manual_review_file'] = str(manual_file)
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)

    result = await manager.sync_hkex_instrument_master()

    assert result['summary']['deactivated_instruments'] == 1
    review_ids = {
        row['instrument_id']
        for row in result['exchanges']['HKEX']['review_required_samples']
    }
    assert '08888.HK' not in review_ids
    manager.db_ops.mark_instrument_delisted.assert_awaited_once()
    assert manager.db_ops.mark_instrument_delisted.await_args.args[0] == '08888.HK'
    assert manager.db_ops.mark_instrument_delisted.await_args.kwargs['delisted_date'] == '2026-05-30'


@pytest.mark.asyncio
async def test_hkex_sync_suspension_evidence_marks_trading_status_zero(tmp_path):
    suspension_file = tmp_path / "hkex_suspension.txt"
    suspension_file.write_text(
        """
        1  HSBC HOLDINGS
        (5)
        20-Jan-2025 19-Jul-2026 1. Conduct an independent forensic investigation
        Link to HKEXnews
        """,
        encoding="utf-8",
    )
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'akshare',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['hkexnews_suspension_main_board_file'] = str(suspension_file)
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    with patch('data_sources.hkex_instrument_master.HKEXSuspensionReportProvider.parse_pdf') as parse_pdf:
        from data_sources.hkex_instrument_master import HKEXSuspensionReportProvider

        parse_pdf.return_value = HKEXSuspensionReportProvider(
            source_url=str(suspension_file),
            market="Main Board",
        ).parse_text(suspension_file.read_text(encoding="utf-8"))

        result = await manager.sync_hkex_instrument_master()

    assert result['summary']['suspended_instruments'] == 1
    assert result['exchanges']['HKEX']['official_suspension_count'] == 1
    manager.db_ops.mark_instrument_suspended.assert_awaited_once()
    assert manager.db_ops.mark_instrument_suspended.await_args.args[0] == '00005.HK'
    assert manager.db_ops.mark_instrument_suspended.await_args.kwargs['source'] == (
        'hkexnews_suspension_report'
    )
    assert manager.db_ops.mark_instrument_suspended.await_args.kwargs['market'] == 'Main Board'


@pytest.mark.asyncio
async def test_hkex_trading_halt_announcement_marks_short_halt_and_does_not_reactivate():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'trading_status': 1,
            'source': 'hkex_securities_list',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    halt_snapshot = HKEXProviderSnapshot(
        source='hkexnews_trading_halt',
        source_url='https://www1.hkexnews.hk/search/titlesearch.xhtml',
        parser_version='test',
        raw_snapshot_hash='halt',
        rows=[
            {
                'instrument_id': '00005.HK',
                'symbol': '00005',
                'name': 'HSBC HOLDINGS',
                'exchange': 'HKEX',
                'type': 'stock',
                'status': 'suspended',
                'is_active': True,
                'trading_status': 0,
                'source': 'hkexnews_trading_halt',
            }
        ],
        diagnostics={'row_count': 1},
    )
    manager._scan_hkex_trading_status_announcements = AsyncMock(return_value=halt_snapshot)

    result = await manager.sync_hkex_instrument_master()

    manager.db_ops.mark_instrument_suspended.assert_awaited_once()
    assert manager.db_ops.mark_instrument_suspended.await_args.args[0] == '00005.HK'
    assert manager.db_ops.mark_instrument_suspended.await_args.kwargs['source'] == 'hkexnews_trading_halt'
    assert manager.db_ops.mark_instrument_suspended.await_args.kwargs.get('market') in {
        None,
        'Main Board',
        'GEM',
    }
    manager.db_ops.mark_instrument_active.assert_not_awaited()
    assert result['exchanges']['HKEX']['source_evidence_policy']['suspension_source_available'] is True
    assert result['exchanges']['HKEX']['official_suspension_count'] == 1


@pytest.mark.asyncio
async def test_hkex_empty_suspension_snapshot_does_not_reactivate_local_suspended(tmp_path):
    dummy_pdf = tmp_path / "empty_suspension.pdf"
    dummy_pdf.write_bytes(b"%PDF-1.4 empty")
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'suspended',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_suspension_report',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
        {
            'instrument_id': '09988.HK',
            'symbol': '09988',
            'name': 'ALIBABA GROUP-SW',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'auto_deactivated_zombie',
            'is_active': 0,
            'source': 'akshare',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['official_securities_list_file'] = str(FIXTURE_DIR / "hkex_securities_list.csv")
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    empty = HKEXProviderSnapshot(
        source='hkexnews_suspension_report',
        source_url='fixture://empty.pdf',
        parser_version='test',
        raw_snapshot_hash='empty',
        rows=[],
        diagnostics={'row_count': 0, 'skipped_count': 0, 'format': 'pdf'},
    )
    with patch(
        'data_sources.hkex_instrument_master.HKEXSuspensionReportProvider.parse_pdf',
        return_value=empty,
    ):
        cfg['hkexnews_suspension_main_board_file'] = str(dummy_pdf)
        result = await manager.sync_hkex_instrument_master()

    reactivated = [
        call.args[0] for call in manager.db_ops.mark_instrument_active.await_args_list
    ]
    assert '00005.HK' not in reactivated
    assert '09988.HK' in reactivated
    assert result['exchanges']['HKEX']['official_suspension_count'] == 0
    assert result['exchanges']['HKEX']['source_evidence_policy']['suspension_source_available'] is False
    assert result['exchanges']['HKEX']['source_evidence_policy']['prolonged_suspension_source_available'] is False
    assert any('0 rows' in warning for warning in result['exchanges']['HKEX']['warnings'])


@pytest.mark.asyncio
async def test_hkex_failed_pdf_does_not_reactivate_report_only_when_halt_exists(tmp_path):
    dummy_pdf = tmp_path / "empty_suspension.pdf"
    dummy_pdf.write_bytes(b"%PDF-1.4 empty")
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'suspended',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_suspension_report',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['official_securities_list_file'] = str(FIXTURE_DIR / "hkex_securities_list.csv")
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    empty = HKEXProviderSnapshot(
        source='hkexnews_suspension_report',
        source_url='fixture://empty.pdf',
        parser_version='test',
        raw_snapshot_hash='empty',
        rows=[],
        diagnostics={'row_count': 0, 'skipped_count': 0, 'format': 'pdf'},
    )
    other_halt = HKEXProviderSnapshot(
        source='hkexnews_trading_halt',
        source_url='https://www1.hkexnews.hk/search/titlesearch.xhtml',
        parser_version='test',
        raw_snapshot_hash='halt',
        rows=[
            {
                'instrument_id': '08888.HK',
                'status': 'suspended',
                'trading_status': 0,
                'source': 'hkexnews_trading_halt',
            }
        ],
        diagnostics={'row_count': 1},
    )
    manager._scan_hkex_trading_status_announcements = AsyncMock(
        return_value=[empty, other_halt]
    )
    with patch(
        'data_sources.hkex_instrument_master.HKEXSuspensionReportProvider.parse_pdf',
        return_value=empty,
    ):
        cfg['hkexnews_suspension_main_board_file'] = str(dummy_pdf)
        result = await manager.sync_hkex_instrument_master()

    reactivated = [
        call.args[0] for call in manager.db_ops.mark_instrument_active.await_args_list
    ]
    assert '00005.HK' not in reactivated
    assert result['exchanges']['HKEX']['source_evidence_policy']['suspension_source_available'] is True
    assert result['exchanges']['HKEX']['source_evidence_policy']['prolonged_suspension_source_available'] is False


@pytest.mark.asyncio
async def test_hkex_resumption_reactivates_local_suspended_when_halt_source_available():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'suspended',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_trading_halt',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    other_halt = HKEXProviderSnapshot(
        source='hkexnews_trading_halt',
        source_url='https://www1.hkexnews.hk/search/titlesearch.xhtml',
        parser_version='test',
        raw_snapshot_hash='halt',
        rows=[
            {
                'instrument_id': '08888.HK',
                'symbol': '08888',
                'name': 'OTHER HALT',
                'exchange': 'HKEX',
                'type': 'stock',
                'status': 'suspended',
                'is_active': True,
                'trading_status': 0,
                'source': 'hkexnews_trading_halt',
            }
        ],
        diagnostics={'row_count': 1},
    )
    manager._scan_hkex_trading_status_announcements = AsyncMock(return_value=other_halt)

    result = await manager.sync_hkex_instrument_master()

    manager.db_ops.mark_instrument_active.assert_awaited()
    assert manager.db_ops.mark_instrument_active.await_args.args[0] == '00005.HK'
    manager.db_ops.mark_instrument_suspended.assert_not_awaited()
    assert result['exchanges']['HKEX']['source_evidence_policy']['suspension_source_available'] is True


@pytest.mark.asyncio
async def test_hkex_later_resumption_reactivates_pdf_suspended_name(tmp_path):
    suspension_file = tmp_path / "hkex_suspension.txt"
    suspension_file.write_text(
        """
        (Posted on 31 July 2026)
        MONTHLY PROLONGED SUSPENSION STATUS REPORT (MAIN BOARD)
        (as at 31 July 2026)
        1  HSBC HOLDINGS
        (5)
        20-Jan-2025 19-Jul-2026 1. Conduct an independent forensic investigation
        Link to HKEXnews
        """,
        encoding="utf-8",
    )
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'suspended',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_suspension_report',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['hkexnews_suspension_main_board_file'] = str(suspension_file)
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    resume_snapshot = HKEXProviderSnapshot(
        source='hkexnews_trading_halt',
        source_url='https://www1.hkexnews.hk/search/titlesearch.xhtml',
        parser_version='test',
        raw_snapshot_hash='resume',
        rows=[
            {
                'instrument_id': '00005.HK',
                'symbol': '00005',
                'name': 'HSBC HOLDINGS',
                'exchange': 'HKEX',
                'type': 'stock',
                'status': 'active',
                'is_active': True,
                'trading_status': 1,
                'source': 'hkexnews_trading_resumption',
                'lifecycle_evidence_at': '2026-08-17T00:46:00+00:00',
            }
        ],
        diagnostics={'row_count': 1},
    )
    manager._scan_hkex_trading_status_announcements = AsyncMock(
        return_value=resume_snapshot
    )
    with patch(
        'data_sources.hkex_instrument_master.HKEXSuspensionReportProvider.parse_pdf'
    ) as parse_pdf:
        from data_sources.hkex_instrument_master import HKEXSuspensionReportProvider

        parse_pdf.return_value = HKEXSuspensionReportProvider(
            source_url=str(suspension_file),
            market='Main Board',
        ).parse_text(suspension_file.read_text(encoding='utf-8'))
        result = await manager.sync_hkex_instrument_master()

    manager.db_ops.mark_instrument_active.assert_awaited()
    assert manager.db_ops.mark_instrument_active.await_args.args[0] == '00005.HK'
    assert (
        manager.db_ops.mark_instrument_active.await_args.kwargs['source']
        == 'hkexnews_trading_resumption'
    )
    manager.db_ops.mark_instrument_suspended.assert_not_awaited()
    assert result['exchanges']['HKEX']['source_evidence_policy'][
        'prolonged_suspension_source_available'
    ] is True


def _prolonged_suspension_text(code: str, name: str) -> str:
    return f"""
        1  {name}
        ({code})
        20-Jan-2025 19-Jul-2026 1. Conduct an independent forensic investigation
        Link to HKEXnews
        """


@pytest.mark.asyncio
async def test_hkex_failed_main_board_pdf_does_not_reactivate_from_gem_list(tmp_path):
    mb_pdf = tmp_path / "psuspenrep_mb.pdf"
    gem_pdf = tmp_path / "psuspenrep_gem.pdf"
    mb_pdf.write_bytes(b"%PDF-1.4 mb")
    gem_pdf.write_bytes(b"%PDF-1.4 gem")
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'suspended',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_suspension_report',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
        {
            'instrument_id': '09988.HK',
            'symbol': '09988',
            'name': 'ALIBABA GROUP-SW',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'suspended',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_suspension_report',
            'market': 'GEM',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
        {
            'instrument_id': '00823.HK',
            'symbol': '00823',
            'name': 'LINK REIT',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'trading_status': 1,
            'source': 'hkex_securities_list',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['hkexnews_suspension_main_board_file'] = str(mb_pdf)
    cfg['hkexnews_suspension_gem_file'] = str(gem_pdf)
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)

    def fake_parse(self, raw_pdf):
        if self.market == "Main Board":
            raise RuntimeError("GPU PDF profile requires a healthy isolated CUDA OCR worker")
        from data_sources.hkex_instrument_master import HKEXSuspensionReportProvider

        return HKEXSuspensionReportProvider(
            source_url=str(gem_pdf),
            market="GEM",
        ).parse_text(_prolonged_suspension_text("823", "LINK REIT"))

    with patch(
        "data_sources.hkex_instrument_master.HKEXSuspensionReportProvider.parse_pdf",
        new=fake_parse,
    ):
        result = await manager.sync_hkex_instrument_master()

    reactivated = [
        call.args[0] for call in manager.db_ops.mark_instrument_active.await_args_list
    ]
    suspended = [
        call.args[0] for call in manager.db_ops.mark_instrument_suspended.await_args_list
    ]
    policy = result['exchanges']['HKEX']['source_evidence_policy']
    assert '00005.HK' not in reactivated
    assert '09988.HK' in reactivated
    assert '00823.HK' in suspended
    assert policy['prolonged_suspension_available_markets'] == ['GEM']
    assert policy['prolonged_suspension_all_configured_available'] is False
    assert policy['prolonged_suspension_source_available'] is True
    assert any('Main Board' in warning for warning in result['exchanges']['HKEX']['warnings'])
    assert result['exchanges']['HKEX']['source_usage']['hkexnews_suspension_report:GEM'] == 1
    assert 'hkexnews_suspension_report:Main Board' not in result['exchanges']['HKEX']['source_usage']
    assert result['exchanges']['HKEX']['allowed_reactivation_count'] == 1


@pytest.mark.asyncio
async def test_hkex_failed_gem_pdf_does_not_clear_gem_pdf_suspension(tmp_path):
    mb_pdf = tmp_path / "psuspenrep_mb.pdf"
    gem_pdf = tmp_path / "psuspenrep_gem.pdf"
    mb_pdf.write_bytes(b"%PDF-1.4 mb")
    gem_pdf.write_bytes(b"%PDF-1.4 gem")
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'suspended',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_suspension_report',
            'market': 'Main Board',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
        {
            'instrument_id': '09988.HK',
            'symbol': '09988',
            'name': 'ALIBABA GROUP-SW',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'suspended',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_suspension_report',
            'market': 'GEM',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        },
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['hkexnews_suspension_main_board_file'] = str(mb_pdf)
    cfg['hkexnews_suspension_gem_file'] = str(gem_pdf)
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)

    def fake_parse(self, raw_pdf):
        if self.market == "GEM":
            raise RuntimeError("GEM suspension report unavailable")
        from data_sources.hkex_instrument_master import HKEXSuspensionReportProvider

        return HKEXSuspensionReportProvider(
            source_url=str(mb_pdf),
            market="Main Board",
        ).parse_text(_prolonged_suspension_text("5", "HSBC HOLDINGS"))

    with patch(
        "data_sources.hkex_instrument_master.HKEXSuspensionReportProvider.parse_pdf",
        new=fake_parse,
    ):
        result = await manager.sync_hkex_instrument_master()

    reactivated = [
        call.args[0] for call in manager.db_ops.mark_instrument_active.await_args_list
    ]
    policy = result['exchanges']['HKEX']['source_evidence_policy']
    assert '00005.HK' not in reactivated
    assert '09988.HK' not in reactivated
    assert policy['prolonged_suspension_available_markets'] == ['Main Board']
    assert policy['prolonged_suspension_all_configured_available'] is False


@pytest.mark.asyncio
async def test_hkex_later_resumption_still_clears_pdf_name_when_other_market_fails(tmp_path):
    mb_pdf = tmp_path / "psuspenrep_mb.pdf"
    gem_pdf = tmp_path / "psuspenrep_gem.pdf"
    mb_pdf.write_bytes(b"%PDF-1.4 mb")
    gem_pdf.write_bytes(b"%PDF-1.4 gem")
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'suspended',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_suspension_report',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['hkexnews_suspension_main_board_file'] = str(mb_pdf)
    cfg['hkexnews_suspension_gem_file'] = str(gem_pdf)
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    resume_snapshot = HKEXProviderSnapshot(
        source='hkexnews_trading_halt',
        source_url='https://www1.hkexnews.hk/search/titlesearch.xhtml',
        parser_version='test',
        raw_snapshot_hash='resume',
        rows=[
            {
                'instrument_id': '00005.HK',
                'symbol': '00005',
                'name': 'HSBC HOLDINGS',
                'exchange': 'HKEX',
                'type': 'stock',
                'status': 'active',
                'is_active': True,
                'trading_status': 1,
                'source': 'hkexnews_trading_resumption',
                'lifecycle_evidence_at': '2026-08-17T00:46:00+00:00',
            }
        ],
        diagnostics={'row_count': 1},
    )
    manager._scan_hkex_trading_status_announcements = AsyncMock(
        return_value=resume_snapshot
    )

    def fake_parse(self, raw_pdf):
        if self.market == "Main Board":
            raise RuntimeError("main board PDF unavailable")
        from data_sources.hkex_instrument_master import HKEXSuspensionReportProvider

        return HKEXSuspensionReportProvider(
            source_url=str(gem_pdf),
            market="GEM",
        ).parse_text(_prolonged_suspension_text("823", "LINK REIT"))

    with patch(
        "data_sources.hkex_instrument_master.HKEXSuspensionReportProvider.parse_pdf",
        new=fake_parse,
    ):
        result = await manager.sync_hkex_instrument_master()

    manager.db_ops.mark_instrument_active.assert_awaited()
    assert manager.db_ops.mark_instrument_active.await_args.args[0] == '00005.HK'
    assert (
        manager.db_ops.mark_instrument_active.await_args.kwargs['source']
        == 'hkexnews_trading_resumption'
    )
    assert result['exchanges']['HKEX']['source_evidence_policy'][
        'prolonged_suspension_all_configured_available'
    ] is False


@pytest.mark.asyncio
async def test_hkex_trading_arrangement_keeps_listed_status_and_clears_trading_status():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'trading_status': 1,
            'source': 'hkex_securities_list',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    arrangement = HKEXProviderSnapshot(
        source='hkexnews_trading_eligibility',
        source_url='https://www1.hkexnews.hk/search/titlesearch.xhtml',
        parser_version='test',
        raw_snapshot_hash='elig',
        rows=[
            {
                'instrument_id': '00005.HK',
                'symbol': '00005',
                'name': 'HSBC HOLDINGS',
                'exchange': 'HKEX',
                'type': 'stock',
                'status': 'active',
                'is_active': True,
                'trading_status': 0,
                'source': 'hkexnews_trading_arrangement',
            }
        ],
        diagnostics={'row_count': 1},
    )
    manager._scan_hkex_trading_status_announcements = AsyncMock(return_value=arrangement)

    await manager.sync_hkex_instrument_master()

    manager.db_ops.mark_instrument_suspended.assert_not_awaited()
    manager.db_ops.mark_instrument_untradable.assert_awaited_once()
    assert manager.db_ops.mark_instrument_untradable.await_args.args[0] == '00005.HK'
    assert (
        manager.db_ops.mark_instrument_untradable.await_args.kwargs['source']
        == 'hkexnews_trading_arrangement'
    )
    safe_rows = manager.db_ops.save_instruments_batch.await_args.args[0]
    by_id = {row['instrument_id']: row for row in safe_rows}
    assert by_id['00005.HK']['status'] == 'active'
    assert by_id['00005.HK']['trading_status'] == 0


@pytest.mark.asyncio
async def test_hkex_incomplete_announcement_scan_does_not_restore_untradable():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_trading_arrangement',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    manager._scan_hkex_trading_status_announcements = AsyncMock(
        return_value={
            'snapshots': [],
            'scan': {
                'status': 'failed',
                'is_complete': False,
                'errors': ['hkexnews trading_arrangement request failed'],
                'stop_reason': 'request_failed',
            },
        }
    )

    result = await manager.sync_hkex_instrument_master()

    safe_rows = manager.db_ops.save_instruments_batch.await_args.args[0]
    by_id = {row['instrument_id']: row for row in safe_rows}
    assert by_id['00005.HK']['status'] == 'active'
    assert by_id['00005.HK']['trading_status'] == 0
    manager.db_ops.mark_instrument_untradable.assert_not_awaited()
    assert result['exchanges']['HKEX']['source_evidence_policy'][
        'trading_status_scan_complete'
    ] is False


@pytest.mark.asyncio
async def test_hkex_disabled_announcement_scan_does_not_restore_untradable():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_trading_arrangement',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['trading_status_announcement_scan_enabled'] = False
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)

    result = await manager.sync_hkex_instrument_master()

    safe_rows = manager.db_ops.save_instruments_batch.await_args.args[0]
    by_id = {row['instrument_id']: row for row in safe_rows}
    assert by_id['00005.HK']['trading_status'] == 0
    assert result['exchanges']['HKEX']['source_evidence_policy'][
        'untradable_restore_allowed'
    ] is False
    assert result['exchanges']['HKEX']['trading_status_scan']['status'] == 'disabled'


@pytest.mark.asyncio
async def test_hkex_product_cessation_survives_successful_empty_scan():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_product_cessation',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    manager._scan_hkex_trading_status_announcements = AsyncMock(
        return_value={
            'snapshots': [],
            'scan': {
                'status': 'success_empty',
                'is_complete': True,
                'errors': [],
                'stop_reason': 'complete',
            },
        }
    )

    await manager.sync_hkex_instrument_master()

    safe_rows = manager.db_ops.save_instruments_batch.await_args.args[0]
    by_id = {row['instrument_id']: row for row in safe_rows}
    assert by_id['00005.HK']['trading_status'] == 0
    assert by_id['00005.HK']['source'] == 'hkexnews_product_cessation'


@pytest.mark.asyncio
async def test_hkex_product_cessation_restored_by_manual_review_active(tmp_path):
    manual_file = tmp_path / "hkex_manual_review.json"
    manual_file.write_text(
        """
        [
          {
            "instrument_id": "00005.HK",
            "action": "active",
            "effective_date": "2026-08-20",
            "reason": "operator restored misclassified product cessation"
          }
        ]
        """,
        encoding="utf-8",
    )
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_product_cessation',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['manual_review_file'] = str(manual_file)
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    manager._scan_hkex_trading_status_announcements = AsyncMock(
        return_value={
            'snapshots': [
                HKEXProviderSnapshot(
                    source='hkexnews_trading_eligibility',
                    source_url='https://www1.hkexnews.hk/search/titlesearch.xhtml',
                    parser_version='test',
                    raw_snapshot_hash='cessation',
                    rows=[
                        {
                            'instrument_id': '00005.HK',
                            'symbol': '00005',
                            'name': 'HSBC HOLDINGS',
                            'status': 'active',
                            'trading_status': 0,
                            'source': 'hkexnews_product_cessation',
                            'lifecycle_evidence_at': '2026-07-28T04:00:00+00:00',
                        }
                    ],
                )
            ],
            'scan': {
                'status': 'success',
                'is_complete': True,
                'errors': [],
                'stop_reason': 'complete',
            },
        }
    )

    await manager.sync_hkex_instrument_master()

    safe_rows = manager.db_ops.save_instruments_batch.await_args.args[0]
    by_id = {row['instrument_id']: row for row in safe_rows}
    assert by_id['00005.HK']['trading_status'] == 1
    assert by_id['00005.HK']['source'] == 'hkex_manual_review'
    manager.db_ops.mark_instrument_untradable.assert_not_awaited()


@pytest.mark.asyncio
async def test_hkex_product_cessation_restored_by_later_official_resumption():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_product_cessation',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    manager._scan_hkex_trading_status_announcements = AsyncMock(
        return_value={
            'snapshots': [
                HKEXProviderSnapshot(
                    source='hkexnews_trading_eligibility',
                    source_url='https://www1.hkexnews.hk/search/titlesearch.xhtml',
                    parser_version='test',
                    raw_snapshot_hash='cessation',
                    rows=[
                        {
                            'instrument_id': '00005.HK',
                            'symbol': '00005',
                            'name': 'HSBC HOLDINGS',
                            'status': 'active',
                            'trading_status': 0,
                            'source': 'hkexnews_product_cessation',
                            'lifecycle_evidence_at': '2026-07-28T04:00:00+00:00',
                        }
                    ],
                ),
                HKEXProviderSnapshot(
                    source='hkexnews_trading_resumption',
                    source_url='https://www1.hkexnews.hk/search/titlesearch.xhtml',
                    parser_version='test',
                    raw_snapshot_hash='resume',
                    rows=[
                        {
                            'instrument_id': '00005.HK',
                            'symbol': '00005',
                            'name': 'HSBC HOLDINGS',
                            'status': 'active',
                            'trading_status': 1,
                            'source': 'hkexnews_trading_resumption',
                            'lifecycle_evidence_at': '2026-08-17T00:46:00+00:00',
                        }
                    ],
                )
            ],
            'scan': {
                'status': 'success',
                'is_complete': True,
                'errors': [],
                'stop_reason': 'complete',
            },
        }
    )

    await manager.sync_hkex_instrument_master()

    safe_rows = manager.db_ops.save_instruments_batch.await_args.args[0]
    by_id = {row['instrument_id']: row for row in safe_rows}
    assert by_id['00005.HK']['trading_status'] == 1
    assert by_id['00005.HK']['source'] == 'hkexnews_trading_resumption'
    manager.db_ops.mark_instrument_untradable.assert_not_awaited()


@pytest.mark.asyncio
async def test_hkex_product_cessation_with_reached_resume_date_can_restore():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_product_cessation',
            'expected_resume_date': '2026-01-02',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    manager._scan_hkex_trading_status_announcements = AsyncMock(
        return_value={
            'snapshots': [],
            'scan': {
                'status': 'success_empty',
                'is_complete': True,
                'errors': [],
                'stop_reason': 'complete',
            },
        }
    )

    await manager.sync_hkex_instrument_master()

    safe_rows = manager.db_ops.save_instruments_batch.await_args.args[0]
    by_id = {row['instrument_id']: row for row in safe_rows}
    assert by_id['00005.HK']['trading_status'] == 1
    assert by_id['00005.HK']['source'] != 'hkexnews_product_cessation'


@pytest.mark.asyncio
async def test_hkex_expired_trading_arrangement_can_restore_after_complete_empty_scan():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00005.HK',
            'symbol': '00005',
            'name': 'HSBC HOLDINGS',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'trading_status': 0,
            'source': 'hkexnews_trading_arrangement',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    cfg = _hkex_sync_config("lifecycle_write")
    cfg['trading_status_announcement_scan_enabled'] = True
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=cfg)
    manager._scan_hkex_trading_status_announcements = AsyncMock(
        return_value={
            'snapshots': [],
            'scan': {
                'status': 'success_empty',
                'is_complete': True,
                'errors': [],
                'stop_reason': 'complete',
            },
        }
    )

    await manager.sync_hkex_instrument_master()

    safe_rows = manager.db_ops.save_instruments_batch.await_args.args[0]
    by_id = {row['instrument_id']: row for row in safe_rows}
    assert by_id['00005.HK']['trading_status'] == 1


@pytest.mark.asyncio
async def test_hkex_delisting_writes_without_official_active_rows():
    manager = _manager()
    _attach_hkex_mock_db(manager, local_rows=[
        {
            'instrument_id': '00907.HK',
            'symbol': '00907',
            'name': 'KAISER OPTICAL',
            'exchange': 'HKEX',
            'type': 'stock',
            'status': 'active',
            'is_active': 1,
            'source': 'akshare',
            'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        }
    ])
    manager._get_hkex_instrument_master_sync_config = Mock(
        return_value=_hkex_sync_config("lifecycle_write")
    )
    delisted_row = {
        'instrument_id': '00907.HK',
        'symbol': '00907',
        'name': 'KAISER OPTICAL',
        'exchange': 'HKEX',
        'type': 'stock',
        'status': 'delisted',
        'is_active': False,
        'trading_status': 0,
        'source': 'hkexnews_delisted_list',
        'delisted_date': '2026-05-24',
    }
    manager._fetch_hkex_instrument_master_sources = AsyncMock(return_value={
        'snapshots': [
            HKEXProviderSnapshot(
                source='hkexnews_delisted_list',
                source_url='fixture://delisted',
                parser_version='test',
                raw_snapshot_hash='delisted_hash',
                rows=[delisted_row],
            ),
        ],
        'official_active_rows': [],
        'official_delisted_rows': [delisted_row],
        'supplemental_rows': [],
        'suspension_rows': [],
        'untradable_rows': [],
        'warnings': ['HKEX official active source returned no rows'],
        'errors': [],
    })

    result = await manager.sync_hkex_instrument_master()

    manager.db_ops.mark_instrument_delisted.assert_awaited_once()
    assert manager.db_ops.mark_instrument_delisted.await_args.args[0] == '00907.HK'
    manager.db_ops.mark_instrument_active.assert_not_awaited()
    manager.db_ops.save_instruments_batch.assert_not_awaited()
    assert result['summary']['deactivated_instruments'] == 1


@pytest.mark.asyncio
async def test_governance_dispatches_hkex_to_hkex_policy_when_enabled():
    manager = _manager()
    manager.db_ops = Mock()
    manager.db_ops.execute_read_query = AsyncMock(return_value=[])
    manager.sync_instrument_master = AsyncMock()
    manager.sync_hkex_instrument_master = AsyncMock(return_value={
        'status': 'success',
        'summary': {'exchanges': ['HKEX'], 'added_instruments': 0, 'deactivated_instruments': 0, 'active_count': 3},
        'exchanges': {'HKEX': {'status': 'success'}},
        'warnings': [],
        'errors': [],
    })
    manager._get_instrument_master_governance_config = Mock(return_value={
        'enabled': True,
        'reuse_fresh_master': False,
        'skip_for_backfill': True,
        'continue_on_failure': True,
        'timeout_sec': 30,
        'freshness_threshold_hours': 48,
        'pytdx_validation_enabled': False,
        'supported_exchanges': ['SSE', 'SZSE', 'BSE', 'HKEX'],
    })
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=_hkex_sync_config("lifecycle_write"))

    result = await manager.ensure_instrument_master_fresh(
        ['HKEX'],
        job_name='hk_daily_data_update',
        force_refresh=True,
    )

    assert result['status'] == 'success'
    assert result['action'] == 'synced'
    assert result['exchanges']['HKEX']['status'] == 'success'
    manager.sync_hkex_instrument_master.assert_awaited_once_with(mode='lifecycle_write', timeout_sec=30)
    manager.sync_instrument_master.assert_not_awaited()


@pytest.mark.asyncio
async def test_resolve_hkex_current_universe_filters_by_metadata_and_propagates_readiness():
    manager = _manager()
    manager._get_hkex_instrument_master_sync_config = Mock(return_value=_hkex_sync_config("audit_only"))
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[
        {'instrument_id': '00005.HK', 'symbol': '00005', 'exchange': 'HKEX', 'type': 'stock'},
        {'instrument_id': '89988.HK', 'symbol': '89988', 'exchange': 'HKEX', 'type': 'stock'},
        {'instrument_id': '11000.HK', 'symbol': '11000', 'exchange': 'HKEX', 'type': 'stock'},
    ])
    manager.db_ops.execute_read_query = AsyncMock(return_value=[
        {
            'instrument_id': '00005.HK',
            'product_type': 'ordinary_equity',
            'research_scope': 'equity',
            'canonical_instrument_id': '00005.HK',
            'is_canonical': 1,
            'counter_currency': 'HKD',
        },
        {
            'instrument_id': '89988.HK',
            'product_type': 'ordinary_equity',
            'research_scope': 'equity',
            'canonical_instrument_id': '09988.HK',
            'is_canonical': 0,
            'counter_currency': 'CNY',
        },
        {
            'instrument_id': '11000.HK',
            'product_type': 'cbbc',
            'research_scope': 'exclude',
            'canonical_instrument_id': '11000.HK',
            'is_canonical': 1,
            'counter_currency': 'HKD',
        },
    ])

    result = await manager.resolve_hkex_current_universe(
        governance={'status': 'warning'},
        ensure_governance=False,
    )

    assert result['readiness'] == 'degraded'
    assert result['instrument_count'] == 1
    assert result['instruments'][0]['instrument_id'] == '00005.HK'
    assert result['excluded_count'] == 2
    assert result['warnings'] == ['HKEX master governance status is warning']


@pytest.mark.asyncio
async def test_resolve_hkex_current_universe_degrades_when_metadata_missing():
    manager = _manager()
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[
        {'instrument_id': '00005.HK', 'symbol': '00005', 'exchange': 'HKEX', 'type': 'stock'},
    ])
    manager.db_ops.execute_read_query = AsyncMock(return_value=[])

    result = await manager.resolve_hkex_current_universe(
        governance={'status': 'success'},
        ensure_governance=False,
    )

    assert result['readiness'] == 'degraded'
    assert result['instrument_count'] == 1
    assert result['warnings'] == ['HKEX product metadata unavailable; falling back to active instruments']


@pytest.mark.asyncio
async def test_governance_skips_historical_job_by_default():
    manager = _manager()
    manager.sync_instrument_master = AsyncMock()

    result = await manager.ensure_instrument_master_fresh(
        ['SSE'],
        job_name='valuation_history_rebuild',
        job_type='historical',
        target_date=date.today() - timedelta(days=3),
    )

    assert result['status'] == 'skipped'
    assert result['reason'] == 'historical_current_master_governance_skipped'
    manager.sync_instrument_master.assert_not_awaited()


@pytest.mark.asyncio
async def test_governance_failure_continuation_policy():
    manager = _manager()
    manager.db_ops = Mock()
    manager.db_ops.execute_read_query = AsyncMock(return_value=[])
    manager.sync_instrument_master = AsyncMock(return_value={
        'status': 'error',
        'summary': {},
        'exchanges': {},
        'warnings': [],
        'errors': ['boom'],
    })

    result = await manager.ensure_instrument_master_fresh(
        ['SSE'],
        job_name='financial_summary_shadow_sync',
        continue_on_failure=True,
    )

    assert result['status'] == 'error'
    assert result['continued_on_failure'] is True

    with pytest.raises(RuntimeError):
        await manager.ensure_instrument_master_fresh(
            ['SSE'],
            job_name='financial_summary_shadow_sync',
            continue_on_failure=False,
        )


def test_bse_delisting_title_classifier_separates_terminal_and_risk_events():
    assert (
        DataManager._classify_bse_delisting_title("关于公司股票终止上市暨摘牌的公告")
        == "confirmed_delisted"
    )
    assert (
        DataManager._classify_bse_delisting_title("关于收到北京证券交易所拟终止公司股票上市事先告知书的公告")
        == "risk_only"
    )
    assert (
        DataManager._classify_bse_delisting_title("关于通过公开摘牌方式收购某公司股权的进展公告")
        == "irrelevant"
    )


@pytest.mark.asyncio
async def test_bse_delisting_sync_confirms_current_list_disappearance_with_cninfo():
    from instrument_master_delisting import AShareDelistingReconciler, announcement_terminal_evidence
    manager = _manager()
    manager.db_ops = Mock()
    manager.db_ops.mark_instrument_delisted = AsyncMock(return_value=True)
    _terminal_dependencies(manager)
    record = _announcement_record(
        announcement_id="ann-920680", title="关于公司股票终止上市暨摘牌的公告",
        symbols=["920680"], published_at="2025-12-30T16:00:00+00:00",
    )
    evidence = announcement_terminal_evidence(
        record, "证券代码：920680。北京证券交易所决定公司股票终止上市。摘牌日期：2026年1月5日。",
        "920680.BJ",
    )
    assert evidence["delisted_date"] == "2026-01-05"
    row = {"instrument_id": "920680.BJ", "symbol": "920680", "exchange": "BSE",
           "type": "stock", "is_active": True, "status": "active"}
    result = await AShareDelistingReconciler(manager.db_ops, None).reconcile(
        "BSE", {"rows_by_id": {"920680.BJ": row}}, [],
        {"official_current_list_complete": True},
        snapshot={"rows": [evidence], "complete": True, "errors": []},
    )
    assert result["confirmed_count"] == 1
    assert manager.db_ops.mark_instrument_delisted.await_args.kwargs["delisted_date"] == date(2026, 1, 5)


@pytest.mark.asyncio
async def test_bse_delisting_sync_keeps_risk_only_disappearance_unconfirmed():
    from instrument_master_delisting import AShareDelistingReconciler, announcement_terminal_evidence
    manager = _manager()
    manager.db_ops = Mock()
    manager.db_ops.mark_instrument_delisted = AsyncMock(return_value=True)
    _terminal_dependencies(manager)
    record = _announcement_record(
        announcement_id="ann-920305", title="关于公司股票可能被终止上市的风险提示公告",
        symbols=["920305"], published_at="2026-04-28T16:00:00+00:00",
    )
    assert announcement_terminal_evidence(record, "证券代码：920305。可能终止上市。", "920305.BJ") is None
    row = {"instrument_id": "920305.BJ", "symbol": "920305", "exchange": "BSE",
           "type": "stock", "is_active": True, "status": "active"}
    result = await AShareDelistingReconciler(manager.db_ops, None).reconcile(
        "BSE", {"rows_by_id": {"920305.BJ": row}}, [],
        {"official_current_list_complete": True},
        snapshot={"rows": [], "complete": True, "errors": []},
    )
    assert result["unconfirmed_count"] == 1
    manager.db_ops.mark_instrument_delisted.assert_not_awaited()
