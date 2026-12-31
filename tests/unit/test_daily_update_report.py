from datetime import date, datetime
from unittest.mock import AsyncMock, Mock, mock_open, patch

import pytest

from database.connection import DatabaseManager
from database.models import InstrumentDB
from database.operations import DatabaseOperations
from data_manager import DataManager
from utils.report.engine import ReportEngine


def _build_config_manager() -> Mock:
    config = Mock()
    config.get_nested.side_effect = lambda key, default=None: {
        'telegram_config.enabled': False,
        'data_config': {'data_dir': 'data', 'download_chunk_days': 7},
    }.get(key, default)
    config.get.return_value = {'data_dir': 'data', 'download_chunk_days': 7}
    config.get_research_config.return_value = {}
    config.get_settings.return_value.telegram.enabled = False
    return config


async def _ops_for_tmp_db(tmp_path):
    manager = DatabaseManager(str(tmp_path / "daily_report_cdc.db"))
    manager.initialize()
    manager.create_tables()
    ops = DatabaseOperations(auto_initialize=False)
    ops.db = manager
    ops.engine = manager.sync_engine
    ops.async_engine = manager.async_engine
    ops.SessionLocal = manager.SessionLocal
    ops.AsyncSessionLocal = manager.TaskAsyncSessionLocal
    return manager, ops


def _seed_report_instrument(manager):
    with manager.get_session() as session:
        session.add(
            InstrumentDB(
                instrument_id="000001.SZ",
                symbol="000001",
                name="Ping An Bank",
                exchange="SZSE",
                type="stock",
                currency="CNY",
                source="unit",
            )
        )
        session.commit()


def _report_quote(batch_id: str = "b1"):
    return {
        "time": datetime(2026, 7, 10),
        "instrument_id": "000001.SZ",
        "open": 10.0,
        "high": 11.0,
        "low": 9.8,
        "close": 10.5,
        "volume": 1000,
        "amount": 10500.0,
        "turnover": 1.2,
        "pre_close": 10.0,
        "change": 0.5,
        "pct_change": 0.05,
        "tradestatus": 1,
        "factor": 1.0,
        "adjustment_type": "none",
        "is_complete": True,
        "quality_score": 1.0,
        "source": "unit",
        "batch_id": batch_id,
    }


@pytest.mark.asyncio
async def test_generate_daily_update_report_uses_exchange_stats_payload():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    update_results = {
        'exchange_stats': {
            'SSE': {
                'success_count': 2587,
                'failure_count': 0,
                'quotes_added': 2307,
                'total_instruments': 2587,
            },
            'SZSE': {
                'success_count': 3770,
                'failure_count': 0,
                'quotes_added': 2886,
                'total_instruments': 3770,
            },
        }
    }

    report = await manager._generate_daily_update_report(
        ['SSE', 'SZSE'],
        date(2026, 4, 13),
        update_results,
    )

    assert report['summary']['total_instruments_checked'] == 6357
    assert report['summary']['updated_instruments'] == 6357
    assert report['summary']['new_quotes_added'] == 5193
    assert report['summary']['success_rate'] == 100.0
    assert report['exchange_stats']['SSE']['success_count'] == 2587
    assert report['exchange_stats']['SSE']['quotes_count'] == 2307
    assert report['errors'] == []


@pytest.mark.asyncio
async def test_generate_daily_update_report_supports_legacy_flat_payload():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    update_results = {
        'SSE': {
            'success_count': 10,
            'failure_count': 1,
            'quotes_added': 8,
            'total_instruments': 12,
        }
    }

    report = await manager._generate_daily_update_report(
        ['SSE'],
        date(2026, 4, 13),
        update_results,
    )

    assert report['summary']['total_instruments_checked'] == 12
    assert report['summary']['updated_instruments'] == 10
    assert report['summary']['new_quotes_added'] == 8
    assert report['exchange_stats']['SSE']['failure_count'] == 1


@pytest.mark.asyncio
async def test_generate_daily_update_report_includes_changelog_stats():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    changelog_stats = {
        'inserted': 2,
        'changed': 1,
        'unchanged': 7,
        'skipped': 0,
        'failed': 0,
        'changelog_written': 3,
    }
    update_results = {
        'changelog_stats': changelog_stats,
        'exchange_stats': {
            'SSE': {
                'success_count': 10,
                'failure_count': 0,
                'quotes_added': 10,
                'total_instruments': 10,
                'changelog_stats': changelog_stats,
            }
        },
    }

    report = await manager._generate_daily_update_report(
        ['SSE'],
        date(2026, 7, 13),
        update_results,
    )

    assert report['changelog_stats'] == changelog_stats
    assert report['exchange_stats']['SSE']['changelog_stats'] == changelog_stats


@pytest.mark.asyncio
async def test_generate_daily_update_report_includes_factor_diagnostics():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    factor_stats = {
        'SZSE': {
            'status': 'success',
            'failed': 0,
            'diagnostics': {
                'selected_instrument_count': 1,
                'excluded_out_of_window_count': 7,
            },
        },
    }
    watermark = {
        'status': 'partial',
        'per_exchange': {'SZSE': {'status': 'success'}},
    }
    report = await manager._generate_daily_update_report(
        ['SZSE'],
        date(2026, 8, 3),
        {
            'exchange_stats': {
                'SZSE': {
                    'success_count': 8,
                    'failure_count': 0,
                    'quotes_added': 8,
                    'total_instruments': 8,
                },
            },
            'factor_stats': factor_stats,
            'quote_composite_watermark': watermark,
        },
    )

    assert report['factor_stats'] == factor_stats
    assert report['exchange_stats']['SZSE']['factor_stats'] == (
        factor_stats['SZSE']
    )
    assert report['quote_composite_watermark'] == watermark


@pytest.mark.asyncio
async def test_daily_update_report_shows_overlap_unchanged_without_advancing_watermark(tmp_path):
    db_manager, ops = await _ops_for_tmp_db(tmp_path)
    try:
        _seed_report_instrument(db_manager)
        await ops.save_daily_quotes([_report_quote(batch_id="initial")], return_stats=True)
        before = await ops.get_change_watermark(domain="quotes", dataset="daily_quotes")

        overlap_stats = await ops.save_daily_quotes([_report_quote(batch_id="overlap")], return_stats=True)
        after = await ops.get_change_watermark(domain="quotes", dataset="daily_quotes")

        with patch('data_manager.config_manager', _build_config_manager()):
            manager = DataManager()

        update_results = {
            'changelog_stats': overlap_stats,
            'exchange_stats': {
                'SZSE': {
                    'success_count': 1,
                    'failure_count': 0,
                    'quotes_added': 1,
                    'total_instruments': 1,
                    'changelog_stats': overlap_stats,
                }
            },
        }
        report = await manager._generate_daily_update_report(
            ['SZSE'],
            date(2026, 7, 13),
            update_results,
        )

        assert before["latest_sequence"] == after["latest_sequence"]
        assert overlap_stats["unchanged"] == 1
        assert overlap_stats["changelog_written"] == 0
        assert report["changelog_stats"]["unchanged"] == 1
        assert report["changelog_stats"]["changelog_written"] == 0
        assert report["exchange_stats"]["SZSE"]["changelog_stats"]["unchanged"] == 1
    finally:
        await db_manager.close_async()


@pytest.mark.asyncio
async def test_system_status_includes_change_watermark_health():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    manager.db_ops = Mock()
    manager.db_ops.get_database_statistics = AsyncMock(return_value={'fast_mode': True})
    manager.db_ops.get_change_watermark_health = AsyncMock(return_value={
        'enabled': True,
        'latest_by_domain': {'quotes': 3},
        'total_change_rows': 3,
    })
    manager.source_factory = Mock()
    manager.source_factory.health_check_all = AsyncMock(return_value={'akshare': True})

    status = await manager.get_system_status()

    assert status['database'] == {'fast_mode': True}
    assert status['change_watermarks']['latest_by_domain']['quotes'] == 3
    assert status['data_sources'] == {'akshare': True}


@pytest.mark.asyncio
async def test_generate_daily_update_report_marks_idempotent_noop_as_successful():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    update_results = {
        'exchange_stats': {
            'SSE': {
                'success_count': 0,
                'failure_count': 0,
                'quotes_added': 0,
                'total_instruments': 2594,
            },
            'SZSE': {
                'success_count': 0,
                'failure_count': 0,
                'quotes_added': 0,
                'total_instruments': 3281,
            },
        }
    }

    report = await manager._generate_daily_update_report(
        ['SSE', 'SZSE'],
        date(2026, 6, 15),
        update_results,
    )

    assert report['summary']['total_instruments_checked'] == 5875
    assert report['summary']['updated_instruments'] == 0
    assert report['summary']['new_quotes_added'] == 0
    assert report['summary']['success_rate'] == 100.0
    assert report['summary']['no_op'] is True
    assert report['summary']['no_op_reason'] == 'target_date_already_covered'
    assert report['summary']['summary_note'] == '目标日期已覆盖，无新增行情'


@pytest.mark.asyncio
async def test_generate_daily_update_report_includes_instrument_master_sync_payload():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    master_sync = {
        'status': 'warning',
        'summary': {'added_instruments': 14, 'deactivated_instruments': 1, 'active_count': 6690},
        'warnings': ['BSE: pytdx current-list differs from authoritative master data'],
        'errors': [],
    }
    update_results = {
        'success_count': 1,
        'failure_count': 0,
        'total_quotes_added': 1,
        'exchange_stats': {
            'BSE': {
                'success_count': 1,
                'failure_count': 0,
                'quotes_added': 1,
                'total_instruments': 1,
            }
        },
        'instrument_master_sync': master_sync,
    }

    report = await manager._generate_daily_update_report(
        ['BSE'],
        date(2026, 5, 21),
        update_results,
    )

    assert report['instrument_master_sync'] == master_sync


def test_report_engine_formats_instrument_master_sync_warnings():
    engine = ReportEngine()
    summary = engine._format_instrument_master_sync_summary({
        'status': 'warning',
        'summary': {'added_instruments': 14, 'deactivated_instruments': 1, 'active_count': 6690},
        'exchanges': {
            'BSE': {
                'status': 'warning',
                'after': {'active_count': 314},
                'added_count': 14,
                'deactivated_count': 0,
            }
        },
        'warnings': ['BSE: master data freshness exceeds 48h'],
        'errors': [],
    })

    assert '状态: warning' in summary
    assert '新增: 14，停用: 1' in summary
    assert 'BSE 状态=warning 活跃=314 +14/-0' in summary
    assert 'master data freshness exceeds 48h' in summary


def test_report_engine_formats_hkex_instrument_master_source_usage():
    engine = ReportEngine()
    summary = engine._format_instrument_master_sync_summary({
        'status': 'success',
        'summary': {
            'added_instruments': 1,
            'deactivated_instruments': 113,
            'active_count': 3040,
        },
        'exchanges': {
            'HKEX': {
                'status': 'success',
                'after': {'active_count': 3040},
                'added_count': 0,
                'deactivated_count': 0,
                'source_usage': {
                    'hkex_securities_list': 17885,
                    'hkexnews_active_list': 18035,
                    'hkexnews_delisted_list': 864,
                    'akshare_eastmoney_diagnostics_only': 0,
                },
            }
        },
        'warnings': [],
        'errors': [],
    })

    assert 'HKEX 状态=success 活跃=3040 +0/-0' in summary
    assert 'source=unknown' not in summary
    assert 'source=hkex_securities_list+hkexnews_active_list+hkexnews_delisted_list' in summary


def test_daily_update_report_uses_stock_child_for_instrument_master_summary():
    engine = ReportEngine()
    merged_governance = {
        'status': 'warning',
        'summary': {'active_count': 6196, 'master_rows_saved': 1300},
        'exchanges': {
            'SSE': {'status': 'success', 'after': {'active_count': 280}},
            'SZSE': {'status': 'success', 'after': {'active_count': 388}},
            'BSE': {'status': 'warning', 'after': {'active_count': 321}},
        },
        'index_master_governance': {
            'status': 'success',
            'scope': 'a_share_index',
            'summary': {
                'master_rows_saved': 1300,
                'active_count': 668,
                'handled_ambiguous_master_duplicate_groups': 36,
                'csindex_reference_only_count': 10,
            },
            'warnings': [],
            'errors': [],
        },
    }
    stock_child = {
        'status': 'warning',
        'scope': 'a_share_stock',
        'summary': {
            'added_instruments': 0,
            'deactivated_instruments': 0,
            'active_count': 5528,
        },
        'exchanges': {
            'SSE': {
                'status': 'success',
                'after': {'active_count': 2314},
                'added_count': 0,
                'deactivated_count': 0,
            },
            'SZSE': {
                'status': 'success',
                'after': {'active_count': 2893},
                'added_count': 0,
                'deactivated_count': 0,
            },
            'BSE': {
                'status': 'warning',
                'after': {'active_count': 321},
                'added_count': 0,
                'deactivated_count': 0,
            },
        },
        'warnings': ['BSE: BaoStock primary did not contribute rows'],
        'errors': [],
    }
    merged_governance['children'] = [stock_child, merged_governance['index_master_governance']]

    message = engine.generate(
        'daily_update_report',
        {
            'date': '2026-06-17',
            'status': 'success',
            'update_results': {
                'success_count': 6196,
                'failure_count': 0,
                'total_quotes_added': 12371,
                'exchange_stats': {},
                'instrument_master_sync': merged_governance,
                'index_master_governance': merged_governance['index_master_governance'],
            },
            'source': 'Quote System',
            'generated_at': '2026-06-17 20:26:03',
        },
        'telegram',
    )

    assert '活跃合计: 5528' in message
    assert 'SSE 状态=success 活跃=2314 +0/-0' in message
    assert 'SZSE 状态=success 活跃=2893 +0/-0' in message
    assert 'SSE 状态=success 活跃=280' not in message
    assert 'SZSE 状态=success 活跃=388' not in message


def test_daily_update_new_instrument_catchup_window_uses_listed_date():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    window = manager._resolve_daily_update_fetch_window(
        exchange='BSE',
        target_date=date(2026, 6, 15),
        latest_quote_date=None,
        listed_date=datetime(2026, 6, 12),
        catchup_config={
            'enabled': True,
            'exchanges': {'SSE', 'SZSE', 'BSE'},
            'new_instrument_catchup_days': 10,
            'short_gap_catchup_days': 5,
        },
    )

    assert window['reason'] == 'new_instrument_catchup'
    assert window['fetch_start_date'] == date(2026, 6, 12)
    assert not window['capped']


def test_daily_update_short_gap_catchup_window_is_capped():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    window = manager._resolve_daily_update_fetch_window(
        exchange='BSE',
        target_date=date(2026, 6, 15),
        latest_quote_date=datetime(2026, 6, 1),
        listed_date=datetime(2026, 1, 1),
        previous_trading_day=date(2026, 6, 12),
        catchup_config={
            'enabled': True,
            'exchanges': {'SSE', 'SZSE', 'BSE'},
            'new_instrument_catchup_days': 10,
            'short_gap_catchup_days': 5,
        },
    )

    assert window['reason'] == 'short_gap_catchup'
    assert window['fetch_start_date'] == date(2026, 6, 10)
    assert window['capped']


def test_daily_update_weekend_does_not_treat_friday_as_short_gap():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    window = manager._resolve_daily_update_fetch_window(
        exchange='SSE',
        target_date=date(2026, 8, 31),
        latest_quote_date=datetime(2026, 8, 28),
        listed_date=datetime(2020, 1, 1),
        previous_trading_day=date(2026, 8, 28),
        catchup_config={
            'enabled': True,
            'exchanges': {'SSE', 'SZSE', 'BSE'},
            'new_instrument_catchup_days': 10,
            'short_gap_catchup_days': 5,
        },
    )

    assert window['reason'] == 'normal_daily_window'
    assert window['fetch_start_date'] == date(2026, 8, 30)
    assert not window['capped']


def test_daily_update_short_gap_still_triggers_when_behind_previous_trading_day():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    window = manager._resolve_daily_update_fetch_window(
        exchange='SSE',
        target_date=date(2026, 8, 31),
        latest_quote_date=datetime(2026, 8, 27),
        listed_date=datetime(2020, 1, 1),
        previous_trading_day=date(2026, 8, 28),
        catchup_config={
            'enabled': True,
            'exchanges': {'SSE', 'SZSE', 'BSE'},
            'new_instrument_catchup_days': 10,
            'short_gap_catchup_days': 5,
        },
    )

    assert window['reason'] == 'short_gap_catchup'
    assert window['fetch_start_date'] == date(2026, 8, 27)
    assert not window['capped']


def test_daily_update_skips_short_gap_when_previous_trading_day_unknown():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    window = manager._resolve_daily_update_fetch_window(
        exchange='SSE',
        target_date=date(2026, 8, 31),
        latest_quote_date=datetime(2026, 8, 28),
        listed_date=datetime(2020, 1, 1),
        catchup_config={
            'enabled': True,
            'exchanges': {'SSE', 'SZSE', 'BSE'},
            'new_instrument_catchup_days': 10,
            'short_gap_catchup_days': 5,
        },
    )

    assert window['reason'] == 'normal_daily_window'
    assert window['fetch_start_date'] == date(2026, 8, 30)


def test_daily_update_catchup_skips_non_stock_instruments():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    window = manager._resolve_daily_update_fetch_window(
        exchange='SSE',
        target_date=date(2026, 6, 15),
        latest_quote_date=datetime(2026, 6, 1),
        listed_date=datetime(2026, 1, 1),
        instrument_type='index',
        catchup_config={
            'enabled': True,
            'exchanges': {'SSE', 'SZSE', 'BSE'},
            'new_instrument_catchup_days': 10,
            'short_gap_catchup_days': 5,
        },
    )

    assert window['reason'] == 'normal_daily_window'
    assert window['fetch_start_date'] == date(2026, 6, 14)
    assert not window['capped']


@pytest.mark.asyncio
async def test_generate_daily_update_report_includes_catchup_stats():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()

    catchup_stats = {
        'new_instrument_count': 1,
        'short_gap_count': 1,
        'capped_count': 1,
        'skipped_missing_listed_date': 0,
        'catchup_quotes_added': 3,
        'samples': [
            {
                'instrument_id': '920083.BJ',
                'reason': 'new_instrument_catchup',
                'fetch_start_date': '2026-06-11',
                'end_date': '2026-06-15',
                'quotes_added': 2,
            }
        ],
    }
    update_results = {
        'success_count': 1,
        'failure_count': 0,
        'total_quotes_added': 3,
        'catchup_stats': catchup_stats,
        'exchange_stats': {
            'BSE': {
                'success_count': 1,
                'failure_count': 0,
                'quotes_added': 3,
                'total_instruments': 1,
                'catchup_stats': catchup_stats,
            }
        },
    }

    report = await manager._generate_daily_update_report(
        ['BSE'],
        date(2026, 6, 15),
        update_results,
    )

    assert report['catchup_stats'] == catchup_stats
    assert report['exchange_stats']['BSE']['catchup_stats'] == catchup_stats


def test_report_engine_formats_daily_catchup_summary():
    engine = ReportEngine()
    summary = engine._format_daily_catchup_summary({
        'new_instrument_count': 1,
        'short_gap_count': 1,
        'capped_count': 1,
        'skipped_missing_listed_date': 0,
        'catchup_quotes_added': 3,
        'samples': [
            {
                'instrument_id': '920083.BJ',
                'reason': 'new_instrument_catchup',
                'fetch_start_date': '2026-06-11',
                'end_date': '2026-06-15',
                'quotes_added': 2,
            }
        ],
    })

    assert '新股追补: 1' in summary
    assert '短缺口追补: 1' in summary
    assert '920083.BJ' in summary


def test_report_engine_formats_daily_changelog_summary_compactly():
    engine = ReportEngine()
    summary = engine._format_daily_changelog_summary({
        'inserted': 0,
        'changed': 0,
        'unchanged': 7,
        'skipped': 0,
        'failed': 0,
        'changelog_written': 0,
    })

    assert summary == '未变: 7，水位写入: 0'
    assert engine._format_daily_changelog_summary({
        'inserted': 0,
        'changed': 0,
        'unchanged': 0,
        'skipped': 0,
        'failed': 0,
        'changelog_written': 0,
    }) == ''


def test_report_engine_formats_index_master_governance_summary_concisely():
    engine = ReportEngine()
    summary = engine._format_index_master_governance_summary({
        'status': 'success',
        'summary': {
            'master_rows_saved': 2,
            'evidence_rows_saved': 2,
            'active_count': 128,
            'lifecycle_skip_count': 2,
            'direct_terminated_count': 1,
            'inferred_terminated_count': 1,
            'metadata_only_legacy_deactivated_count': 1,
            'invalid_quote_code_deactivated_count': 1,
            'stale_no_quote_count': 6,
            'handled_ambiguous_master_duplicate_groups': 3,
            'csindex_reference_only_count': 4,
            'csindex_active_admitted_count': 2,
            'source_usage': {'cnindex': 2, 'csindex': 6},
            'samples': [
                {
                    'instrument_id': f'48005{i}.SZ',
                    'state': 'calculation_terminated',
                    'confidence': 'series_inferred',
                }
                for i in range(10)
            ],
            'handled_samples': [
                {
                    'instrument_id': '399264.SZ',
                    'state': 'handled_ambiguous_master_duplicate',
                    'classification': 'metadata_only_duplicate_identity',
                }
            ],
        },
        'warnings': [],
        'errors': [],
    })

    assert '状态: success' in summary
    assert '停编跳过: 2' in summary
    assert '直接: 1' in summary
    assert '推断: 1' in summary
    assert 'metadata-only: 1' in summary
    assert 'invalid-quote: 1' in summary
    assert '歧义已处理: 3' in summary
    assert 'CSIndex reference-only: 4' in summary
    assert '警告:' not in summary
    assert summary.count('calculation_terminated') == 5
    assert len(summary) < 900


def test_gap_report_renders_repair_universe_lifecycle_summary():
    engine = ReportEngine()
    message = engine.generate(
        'gap_report',
        {
            'status': 'success',
            'summary': {
                'total_gaps': 2,
                'affected_stocks': 1,
                'severity_distribution': {'low': 2},
                'lifecycle_skipped_instruments': 3,
                'lifecycle_skipped_gap_segments': 4,
            },
            'repair_universe': {
                'skipped_instrument_count': 3,
                'skipped_gap_segment_count': 4,
                'reason_distribution': {'index_lifecycle_stale_no_quote_fallback': 3},
            },
            'repair_universe_summary': (
                "模式: historical_backfill\n"
                "标的: 输入=10，可修复=7，裁剪=1，生命周期跳过=3\n"
                "原因: index_lifecycle_stale_no_quote_fallback=3"
            ),
            'top_affected_stocks': [],
        },
        'telegram',
    )

    assert '*生命周期过滤*' in message
    assert '生命周期跳过=3' in message
    assert 'Lifecycle Skipped Instruments' in message


def test_daily_update_report_does_not_render_nested_catchup_stats_in_exchange_table():
    engine = ReportEngine()
    sample = {
        'instrument_id': '920083.BJ',
        'symbol': '920083',
        'exchange': 'BSE',
        'reason': 'new_instrument_catchup',
        'listed_date': '2026-06-11',
        'latest_quote_date': None,
        'fetch_start_date': '2026-06-11',
        'end_date': '2026-06-12',
        'capped': False,
        'quotes_added': 2,
    }
    catchup_stats = {
        'new_instrument_count': 1,
        'short_gap_count': 17,
        'capped_count': 6,
        'skipped_missing_listed_date': 0,
        'catchup_quotes_added': 24,
        'samples': [sample] * 10,
    }
    message = engine.generate(
        'daily_update_report',
        {
            'date': '2026-06-12',
            'status': 'success',
            'update_results': {
                'success_count': 6688,
                'failure_count': 0,
                'total_quotes_added': 13348,
                'catchup_stats': catchup_stats,
                'exchange_stats': {
                    'SSE': {
                        'success_count': 2594,
                        'failure_count': 0,
                        'quotes_added': 5186,
                        'total_instruments': 2594,
                        'catchup_stats': catchup_stats,
                    },
                    'SZSE': {
                        'success_count': 3774,
                        'failure_count': 0,
                        'quotes_added': 7524,
                        'total_instruments': 3774,
                        'catchup_stats': catchup_stats,
                    },
                    'BSE': {
                        'success_count': 320,
                        'failure_count': 0,
                        'quotes_added': 638,
                        'total_instruments': 320,
                        'catchup_stats': catchup_stats,
                    },
                },
            },
        },
        'telegram',
    )

    assert len(message) < 4000
    assert 'Catchup Stats' not in message
    assert "'samples':" not in message
    assert '*行情追补*' in message


def test_daily_update_report_renders_integrity_samples_without_nested_table_noise():
    engine = ReportEngine()
    integrity_stats = {
        'empty_unresolved': 4,
        'quality_rejected': 0,
        'stale_source': 16,
        'refetched_incomplete': 0,
        'legitimate_no_quote': 0,
        'calendar_unknown': 0,
        'samples': [
            {
                'instrument_id': '000842.SH',
                'symbol': '000842',
                'exchange': 'SSE',
                'category': 'empty_unresolved',
                'skipped_sources': [],
                'transport_error': True,
            },
            {
                'instrument_id': '399691.SZ',
                'symbol': '399691',
                'exchange': 'SZSE',
                'category': 'empty_unresolved',
                'skipped_sources': ['cnindex_a_stock'],
            },
        ],
    }
    message = engine.generate(
        'daily_update_report',
        {
            'date': '2026-08-27',
            'status': 'warning',
            'update_results': {
                'success_count': 6213,
                'failure_count': 4,
                'total_quotes_added': 12423,
                'integrity_stats': integrity_stats,
                'exchange_stats': {
                    'SSE': {
                        'success_count': 2592,
                        'failure_count': 3,
                        'quotes_added': 5184,
                        'total_instruments': 2595,
                        'integrity_stats': integrity_stats,
                    },
                    'SZSE': {
                        'success_count': 3283,
                        'failure_count': 1,
                        'quotes_added': 6563,
                        'total_instruments': 3284,
                    },
                },
            },
        },
        'telegram',
    )

    assert '*完整性*' in message
    assert '未覆盖: 4' in message
    assert '000842.SH' in message
    assert '399691.SZ skipped=cnindex_a_stock' in message
    assert "'samples':" not in message
    assert 'Integrity Stats' not in message


def test_daily_update_report_renders_official_retry_without_nested_table_noise():
    engine = ReportEngine()
    integrity_stats = {
        'empty_unresolved': 1,
        'quality_rejected': 0,
        'stale_source': 16,
        'samples': [
            {
                'instrument_id': '399691.SZ',
                'symbol': '399691',
                'exchange': 'SZSE',
                'category': 'empty_unresolved',
                'skipped_sources': ['cnindex_a_stock'],
                'official_retry': 'empty',
            },
        ],
        'official_retry': {
            'attempted': 4,
            'recovered': 3,
            'still_unresolved': 1,
            'quotes_added': 3,
            'sources': ['primary'],
            'recovered_samples': [
                {'instrument_id': '000842.SH', 'symbol': '000842', 'exchange': 'SSE'},
                {'instrument_id': '000939.SH', 'symbol': '000939', 'exchange': 'SSE'},
            ],
        },
    }
    message = engine.generate(
        'daily_update_report',
        {
            'date': '2026-08-28',
            'status': 'warning',
            'update_results': {
                'success_count': 6216,
                'failure_count': 1,
                'total_quotes_added': 12426,
                'integrity_stats': integrity_stats,
                'official_retry_stats': integrity_stats['official_retry'],
                'exchange_stats': {
                    'SSE': {
                        'success_count': 2595,
                        'failure_count': 0,
                        'quotes_added': 5186,
                        'total_instruments': 2595,
                    },
                    'SZSE': {
                        'success_count': 3283,
                        'failure_count': 1,
                        'quotes_added': 6563,
                        'total_instruments': 3284,
                    },
                },
            },
        },
        'telegram',
    )

    assert '*完整性*' in message
    assert '补拉: 尝试4，挽回3' in message
    assert '源=primary' in message
    assert '挽回样例: 000842.SH；000939.SH' in message
    assert '399691.SZ skipped=cnindex_a_stock retry=empty' in message
    assert "'recovered_samples':" not in message


def test_daily_update_report_renders_changelog_summary_without_nested_table_noise():
    engine = ReportEngine()
    changelog_stats = {
        'inserted': 2,
        'changed': 1,
        'unchanged': 7,
        'skipped': 0,
        'failed': 0,
        'changelog_written': 3,
    }
    message = engine.generate(
        'daily_update_report',
        {
            'date': '2026-07-13',
            'status': 'success',
            'update_results': {
                'success_count': 1,
                'failure_count': 0,
                'total_quotes_added': 10,
                'changelog_stats': changelog_stats,
                'exchange_stats': {
                    'SSE': {
                        'success_count': 1,
                        'failure_count': 0,
                        'quotes_added': 10,
                        'total_instruments': 1,
                        'changelog_stats': changelog_stats,
                    },
                },
            },
        },
        'telegram',
    )

    assert '*增量水位*' in message
    assert '新增: 2，修订: 1，未变: 7，水位写入: 3' in message
    assert 'Changelog Stats' not in message
    assert "'changelog_written':" not in message


def test_daily_update_report_renders_idempotent_noop_note_as_success():
    engine = ReportEngine()
    message = engine.generate(
        'daily_update_report',
        {
            'date': '2026-06-15',
            'status': 'success',
            'update_results': {
                'success_count': 0,
                'failure_count': 0,
                'total_quotes_added': 0,
                'success_rate': 100.0,
                'summary_note': '目标日期已覆盖，无新增行情',
                'exchange_stats': {
                    'SSE': {
                        'success_count': 0,
                        'failure_count': 0,
                        'quotes_added': 0,
                        'total_instruments': 2594,
                    },
                },
            },
        },
        'telegram',
    )

    assert '成功率: 100.0%' in message
    assert '备注: 目标日期已覆盖，无新增行情' in message
    assert '任务执行状态: ✅ success' in message


def test_daily_update_report_renders_index_governance_without_exceeding_message_limit():
    engine = ReportEngine()
    message = engine.generate(
        'daily_update_report',
        {
            'date': '2026-06-12',
            'status': 'success',
            'update_results': {
                'success_count': 20,
                'failure_count': 0,
                'total_quotes_added': 18,
                'exchange_stats': {
                    'SZSE': {
                        'success_count': 20,
                        'failure_count': 0,
                        'quotes_added': 18,
                        'total_instruments': 20,
                    }
                },
                'index_master_governance': {
                    'status': 'success',
                    'summary': {
                        'master_rows_saved': 120,
                        'evidence_rows_saved': 6,
                        'active_count': 118,
                        'lifecycle_skip_count': 6,
                        'direct_terminated_count': 3,
                        'inferred_terminated_count': 3,
                        'stale_no_quote_count': 12,
                        'handled_ambiguous_master_duplicate_groups': 36,
                        'csindex_reference_only_count': 10,
                        'source_usage': {'cnindex': 120, 'csindex': 10},
                        'samples': [
                            {
                                'instrument_id': f'48005{i}.SZ',
                                'state': 'calculation_terminated',
                                'confidence': 'series_inferred',
                                'evidence_url': 'https://example.test/very/long/evidence/url',
                            }
                            for i in range(20)
                        ],
                    },
                    'warnings': [],
                    'errors': [],
                },
            },
            'source': 'Quote System',
            'generated_at': '2026-06-12 21:30:00',
        },
        'telegram',
    )

    assert '*指数主数据治理*' in message
    assert message.count('calculation_terminated') == 5
    assert '歧义已处理: 36' in message
    assert 'CSIndex reference-only: 10' in message
    assert 'CSIndex full-list endpoint is not enabled' not in message
    assert 'very/long/evidence/url' not in message
    assert len(message) < 4096


@pytest.mark.asyncio
async def test_update_daily_data_fetches_new_instrument_from_listed_date():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager.data_config['daily_update_catchup'] = {
        'enabled': True,
        'exchanges': ['SSE', 'SZSE', 'BSE'],
        'new_instrument_catchup_days': 10,
        'short_gap_catchup_days': 5,
        'sample_limit': 10,
    }
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    manager._batch_sync_adjustment_factors = AsyncMock(return_value={'synced': 0})
    manager._generate_daily_update_report = AsyncMock(return_value={})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[
        {
            'instrument_id': '920083.BJ',
            'symbol': '920083',
            'exchange': 'BSE',
            'type': 'stock',
            'listed_date': datetime(2026, 6, 12),
            'source_symbol': '920083',
        }
    ])
    manager.db_ops.get_latest_quote_date = AsyncMock(return_value=None)
    manager.db_ops.save_daily_quotes = AsyncMock(return_value={"inserted": 2, "changed": 0, "unchanged": 0, "failed": 0})
    manager.source_factory = Mock()
    manager.source_factory.get_daily_data = AsyncMock(return_value=[
        {
            'instrument_id': '920083.BJ',
            'time': datetime(2026, 6, 12),
            'open': 1,
            'high': 1,
            'low': 1,
            'close': 1,
            'volume': 1,
            'amount': 1,
            'tradestatus': 1,
            'factor': 1,
        }, {
            'instrument_id': '920083.BJ', 'time': datetime(2026, 6, 15),
            'open': 1, 'high': 1, 'low': 1, 'close': 1, 'volume': 1,
            'amount': 1, 'tradestatus': 1, 'factor': 1,
        }
    ])

    with patch('builtins.open', mock_open()):
        result = await manager.update_daily_data(
            exchanges=['BSE'],
            target_date=date(2026, 6, 15),
            instrument_types=['stock'],
            run_factor_audit=False,
        )

    args = manager.source_factory.get_daily_data.await_args.args
    assert args[3].date() == date(2026, 6, 12)
    manager._maybe_sync_instrument_master_before_daily_update.assert_awaited_once_with(
        ['BSE'],
        date(2026, 6, 15),
        instrument_types=['stock'],
        job_name='daily_data_update',
    )
    assert result['catchup_stats']['new_instrument_count'] == 1
    assert result['catchup_stats']['catchup_quotes_added'] == 2


@pytest.mark.asyncio
async def test_update_daily_data_does_not_catchup_whole_market_after_weekend():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager.data_config['daily_update_catchup'] = {
        'enabled': True,
        'exchanges': ['SSE', 'SZSE', 'BSE'],
        'new_instrument_catchup_days': 10,
        'short_gap_catchup_days': 5,
        'sample_limit': 10,
    }
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    manager._batch_sync_adjustment_factors = AsyncMock(return_value={'synced': 0})
    manager._generate_daily_update_report = AsyncMock(return_value={})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[{
        'instrument_id': '600000.SH',
        'symbol': '600000',
        'exchange': 'SSE',
        'type': 'stock',
        'listed_date': datetime(2020, 1, 1),
        'source_symbol': '600000',
    }])
    manager.db_ops.get_latest_quote_date = AsyncMock(
        return_value=datetime(2026, 8, 28)
    )
    manager.db_ops.get_previous_trading_day = AsyncMock(
        return_value=date(2026, 8, 28)
    )
    manager.db_ops.save_daily_quotes = AsyncMock(return_value={
        'inserted': 1,
        'changed': 0,
        'unchanged': 0,
        'skipped': 0,
        'failed': 0,
        'changelog_written': 1,
    })
    manager.source_factory = Mock()
    manager.source_factory.get_daily_data = AsyncMock(return_value=[{
        'instrument_id': '600000.SH',
        'time': datetime(2026, 8, 31),
        'open': 10,
        'high': 10,
        'low': 10,
        'close': 10,
        'volume': 1,
        'amount': 1,
        'tradestatus': 1,
        'factor': 1,
    }])

    with patch('builtins.open', mock_open()):
        result = await manager.update_daily_data(
            exchanges=['SSE'],
            target_date=date(2026, 8, 31),
            instrument_types=['stock'],
            run_factor_audit=False,
        )

    args = manager.source_factory.get_daily_data.await_args.args
    assert args[3].date() == date(2026, 8, 30)
    manager.db_ops.get_previous_trading_day.assert_any_await(
        'SSE',
        date(2026, 8, 31),
    )
    assert result['catchup_stats']['short_gap_count'] == 0
    assert result['catchup_stats']['catchup_quotes_added'] == 0
    assert result['success_count'] == 1


@pytest.mark.asyncio
async def test_update_daily_data_marks_partial_quote_persistence_as_failure():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    manager._batch_sync_adjustment_factors = AsyncMock(return_value={'synced': 0})
    manager._generate_daily_update_report = AsyncMock(return_value={})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[{
        'instrument_id': '920083.BJ',
        'symbol': '920083',
        'exchange': 'BSE',
        'type': 'stock',
        'listed_date': datetime(2026, 6, 12),
        'source_symbol': '920083',
    }])
    manager.db_ops.get_latest_quote_date = AsyncMock(return_value=None)
    manager.db_ops.save_daily_quotes = AsyncMock(return_value={
        'inserted': 0,
        'changed': 0,
        'unchanged': 0,
        'skipped': 0,
        'failed': 1,
        'changelog_written': 0,
    })
    manager.source_factory = Mock()
    manager.source_factory.get_daily_data = AsyncMock(return_value=[{
        'instrument_id': '920083.BJ',
        'time': datetime(2026, 6, 12),
        'open': 1,
        'high': 1,
        'low': 1,
        'close': 1,
        'volume': 1,
        'amount': 1,
        'tradestatus': 1,
        'factor': 1,
    }])

    with patch('builtins.open', mock_open()):
        result = await manager.update_daily_data(
            exchanges=['BSE'],
            target_date=date(2026, 6, 15),
            instrument_types=['stock'],
            run_factor_audit=False,
        )

    assert result['failure_count'] == 1
    assert result['success_count'] == 0
    assert result['changelog_stats']['failed'] == 1
    manager._batch_sync_adjustment_factors.assert_not_awaited()


@pytest.mark.asyncio
async def test_update_daily_data_does_not_count_empty_quote_as_success():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    manager._generate_daily_update_report = AsyncMock(return_value={})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[{
        'instrument_id': '000001.SZ',
        'symbol': '000001',
        'exchange': 'SZSE',
        'type': 'stock',
        'listed_date': datetime(2020, 1, 1),
    }])
    manager.db_ops.get_latest_quote_date = AsyncMock(return_value=None)
    manager.source_factory = Mock()
    manager.source_factory.get_daily_data = AsyncMock(return_value=[])
    manager.source_factory.last_daily_data_diagnostic = {}

    with patch('builtins.open', mock_open()):
        result = await manager.update_daily_data(
            exchanges=['SZSE'],
            target_date=date(2026, 8, 26),
            instrument_types=['stock'],
            run_factor_audit=False,
        )

    assert manager.source_factory.get_daily_data.await_count == 2
    retry_call = manager.source_factory.get_daily_data.await_args_list[1]
    assert retry_call.kwargs['source_names'] == ['primary']
    assert retry_call.kwargs['ignore_coverage_breaker'] is True
    assert result['success_count'] == 0
    assert result['failure_count'] == 1
    assert result['integrity_stats']['empty_unresolved'] == 1
    assert result['official_retry_stats']['attempted'] == 1
    assert result['official_retry_stats']['recovered'] == 0
    assert result['official_retry_stats']['still_unresolved'] == 1
    assert result['official_retry_stats']['sources'] == ['primary']
    assert result['integrity_stats']['samples'] == [{
        'instrument_id': '000001.SZ',
        'symbol': '000001',
        'exchange': 'SZSE',
        'category': 'empty_unresolved',
        'skipped_sources': [],
        'probed_sources': [],
        'stale_source': False,
        'transport_error': False,
        'official_retry': 'empty',
    }]


@pytest.mark.asyncio
async def test_update_daily_data_retries_empty_unresolved_from_official_source():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    manager._record_a_share_quote_composite_watermark = AsyncMock(
        return_value={'status': 'ok'}
    )
    manager._generate_daily_update_report = AsyncMock(return_value={})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[{
        'instrument_id': '000842.SH',
        'symbol': '000842',
        'exchange': 'SSE',
        'type': 'index',
        'listed_date': datetime(2010, 1, 1),
        'source_symbol': '000842',
    }])
    manager.db_ops.get_latest_quote_date = AsyncMock(return_value=None)
    manager.db_ops.save_daily_quotes = AsyncMock(return_value={
        'inserted': 1,
        'changed': 0,
        'unchanged': 0,
        'skipped': 0,
        'failed': 0,
        'changelog_written': 1,
    })
    manager.source_factory = Mock()

    async def fake_get_daily_data(*_args, **kwargs):
        if kwargs.get('source_names') or kwargs.get('official_source_only'):
            manager.source_factory.last_daily_data_diagnostic = {
                'skipped_sources': [],
                'probed_sources': [],
                'stale_source': False,
                'transport_error': False,
                'source_names': list(kwargs.get('source_names') or ['primary']),
                'ignore_coverage_breaker': True,
            }
            return [{
                'instrument_id': '000842.SH',
                'time': datetime(2026, 8, 28),
                'open': 1,
                'high': 1,
                'low': 1,
                'close': 1,
                'volume': 1,
                'amount': 1,
                'tradestatus': 1,
                'factor': 1,
            }]
        manager.source_factory.last_daily_data_diagnostic = {
            'skipped_sources': ['csindex_a_stock'],
            'probed_sources': [],
            'stale_source': True,
            'transport_error': False,
        }
        return []

    manager.source_factory.get_daily_data = AsyncMock(side_effect=fake_get_daily_data)
    manager.source_factory.last_daily_data_diagnostic = {}

    with patch('builtins.open', mock_open()):
        result = await manager.update_daily_data(
            exchanges=['SSE'],
            target_date=date(2026, 8, 28),
            instrument_types=['index'],
            run_factor_audit=False,
        )

    assert manager.source_factory.get_daily_data.await_count == 2
    retry_call = manager.source_factory.get_daily_data.await_args_list[1]
    assert retry_call.kwargs['source_names'] == ['primary']
    assert retry_call.kwargs['ignore_coverage_breaker'] is True
    assert result['success_count'] == 1
    assert result['failure_count'] == 0
    assert result['integrity_stats']['empty_unresolved'] == 0
    assert result['integrity_stats']['samples'] == []
    assert result['total_quotes_added'] == 1
    assert result['official_retry_stats']['attempted'] == 1
    assert result['official_retry_stats']['recovered'] == 1
    assert result['official_retry_stats']['still_unresolved'] == 0
    assert result['official_retry_stats']['sources'] == ['primary']
    assert result['official_retry_stats']['recovered_samples'] == [{
        'instrument_id': '000842.SH',
        'symbol': '000842',
        'exchange': 'SSE',
        'quotes_added': 1,
    }]
    manager.db_ops.save_daily_quotes.assert_awaited_once()


def test_unresolved_retry_config_reads_sources_and_legacy_key():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager.data_config['daily_update_unresolved_retry'] = {
        'enabled': False,
        'max_instruments': 8,
        'sources': ['csindex', 'cnindex'],
        'exchanges': ['SSE'],
        'ignore_coverage_breaker': False,
    }
    cfg = manager._get_daily_update_unresolved_retry_config()
    assert cfg['enabled'] is False
    assert cfg['max_instruments'] == 8
    assert cfg['sources'] == ['csindex', 'cnindex']
    assert cfg['exchanges'] == {'SSE'}
    assert cfg['ignore_coverage_breaker'] is False

    manager.data_config.pop('daily_update_unresolved_retry')
    manager.data_config['daily_update_official_retry'] = {
        'enabled': True,
        'max_instruments': 3,
        'sources': 'primary',
    }
    legacy = manager._get_daily_update_unresolved_retry_config()
    assert legacy['enabled'] is True
    assert legacy['max_instruments'] == 3
    assert legacy['sources'] == ['primary']
    assert 'SSE' in legacy['exchanges']


@pytest.mark.asyncio
async def test_update_daily_data_skips_unresolved_retry_when_disabled():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager.data_config['daily_update_unresolved_retry'] = {'enabled': False}
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    manager._generate_daily_update_report = AsyncMock(return_value={})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[{
        'instrument_id': '000001.SZ',
        'symbol': '000001',
        'exchange': 'SZSE',
        'type': 'stock',
        'listed_date': datetime(2020, 1, 1),
    }])
    manager.db_ops.get_latest_quote_date = AsyncMock(return_value=None)
    manager.source_factory = Mock()
    manager.source_factory.get_daily_data = AsyncMock(return_value=[])
    manager.source_factory.last_daily_data_diagnostic = {}

    with patch('builtins.open', mock_open()):
        result = await manager.update_daily_data(
            exchanges=['SZSE'],
            target_date=date(2026, 8, 26),
            instrument_types=['stock'],
            run_factor_audit=False,
        )

    assert manager.source_factory.get_daily_data.await_count == 1
    assert result['official_retry_stats']['attempted'] == 0
    assert result['failure_count'] == 1


@pytest.mark.asyncio
async def test_update_daily_data_retries_configured_source_names():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager.data_config['daily_update_unresolved_retry'] = {
        'enabled': True,
        'max_instruments': 50,
        'sources': ['csindex', 'cnindex'],
        'ignore_coverage_breaker': True,
    }
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    manager._generate_daily_update_report = AsyncMock(return_value={})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[{
        'instrument_id': '000842.SH',
        'symbol': '000842',
        'exchange': 'SSE',
        'type': 'index',
        'listed_date': datetime(2010, 1, 1),
    }])
    manager.db_ops.get_latest_quote_date = AsyncMock(return_value=None)
    manager.source_factory = Mock()
    manager.source_factory.get_daily_data = AsyncMock(return_value=[])
    manager.source_factory.last_daily_data_diagnostic = {}

    with patch('builtins.open', mock_open()):
        await manager.update_daily_data(
            exchanges=['SSE'],
            target_date=date(2026, 8, 28),
            instrument_types=['index'],
            run_factor_audit=False,
        )

    retry_call = manager.source_factory.get_daily_data.await_args_list[1]
    assert retry_call.kwargs['source_names'] == ['csindex', 'cnindex']


@pytest.mark.asyncio
async def test_update_daily_data_caps_unresolved_retry_count():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager.data_config['daily_update_unresolved_retry'] = {
        'enabled': True,
        'max_instruments': 1,
        'sources': ['primary'],
    }
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    manager._generate_daily_update_report = AsyncMock(return_value={})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[
        {
            'instrument_id': '000842.SH',
            'symbol': '000842',
            'exchange': 'SSE',
            'type': 'index',
            'listed_date': datetime(2010, 1, 1),
        },
        {
            'instrument_id': '000939.SH',
            'symbol': '000939',
            'exchange': 'SSE',
            'type': 'index',
            'listed_date': datetime(2010, 1, 1),
        },
    ])
    manager.db_ops.get_latest_quote_date = AsyncMock(return_value=None)
    manager.source_factory = Mock()
    manager.source_factory.get_daily_data = AsyncMock(return_value=[])
    manager.source_factory.last_daily_data_diagnostic = {}

    with patch('builtins.open', mock_open()):
        result = await manager.update_daily_data(
            exchanges=['SSE'],
            target_date=date(2026, 8, 28),
            instrument_types=['index'],
            run_factor_audit=False,
        )

    # 2 main-loop fetches + 1 capped retry
    assert manager.source_factory.get_daily_data.await_count == 3
    assert result['official_retry_stats']['attempted'] == 1
    assert result['official_retry_stats']['capped'] is True
    assert result['integrity_stats']['empty_unresolved'] == 2


@pytest.mark.asyncio
async def test_update_daily_data_keeps_valid_target_quote_idempotent():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    manager._batch_sync_adjustment_factors = AsyncMock(return_value={'synced': 0})
    manager._generate_daily_update_report = AsyncMock(return_value={})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[{
        'instrument_id': '000001.SZ',
        'symbol': '000001',
        'exchange': 'SZSE',
        'type': 'stock',
        'listed_date': datetime(2020, 1, 1),
    }])
    manager.db_ops.get_latest_quote_date = AsyncMock(
        return_value=datetime(2026, 8, 26)
    )
    manager.db_ops.get_daily_quote = AsyncMock(return_value={
        'time': datetime(2026, 8, 26),
        'instrument_id': '000001.SZ',
        'open': 10.0,
        'high': 11.0,
        'low': 9.0,
        'close': 10.5,
        'volume': 100,
        'is_complete': True,
    })
    manager.source_factory = Mock()
    manager.source_factory.get_daily_data = AsyncMock(return_value=[])

    with patch('builtins.open', mock_open()):
        result = await manager.update_daily_data(
            exchanges=['SZSE'],
            target_date=date(2026, 8, 26),
            instrument_types=['stock'],
            run_factor_audit=False,
        )

    manager.source_factory.get_daily_data.assert_not_awaited()
    assert result['failure_count'] == 0
    assert result['success_count'] == 0


@pytest.mark.asyncio
async def test_update_daily_data_preserves_results_when_watermark_write_fails():
    with patch('data_manager.config_manager', _build_config_manager()):
        manager = DataManager()
    manager._maybe_sync_instrument_master_before_daily_update = AsyncMock(
        return_value={'status': 'success', 'action': 'synced'}
    )
    manager._record_a_share_quote_composite_watermark = AsyncMock(
        side_effect=RuntimeError('watermark unavailable')
    )
    manager._batch_sync_adjustment_factors = AsyncMock(return_value={'synced': 0})
    manager._generate_daily_update_report = AsyncMock(return_value={})
    manager.db_ops = Mock()
    manager.db_ops.get_active_instruments = AsyncMock(return_value=[{
        'instrument_id': '920083.BJ',
        'symbol': '920083',
        'exchange': 'BSE',
        'type': 'stock',
        'listed_date': datetime(2026, 6, 12),
        'source_symbol': '920083',
    }])
    manager.db_ops.get_latest_quote_date = AsyncMock(return_value=None)
    manager.db_ops.save_daily_quotes = AsyncMock(return_value={
        'inserted': 1,
        'changed': 0,
        'unchanged': 0,
        'skipped': 0,
        'failed': 0,
        'changelog_written': 1,
    })
    manager.source_factory = Mock()
    manager.source_factory.get_daily_data = AsyncMock(return_value=[{
        'instrument_id': '920083.BJ', 'time': datetime(2026, 6, 15),
        'open': 1, 'high': 1, 'low': 1, 'close': 1, 'volume': 1,
        'amount': 1, 'tradestatus': 1, 'factor': 1,
    }])

    with patch('builtins.open', mock_open()):
        result = await manager.update_daily_data(
            exchanges=['BSE'],
            target_date=date(2026, 6, 15),
            instrument_types=['stock'],
            run_factor_audit=False,
        )

    assert result['success_count'] == 1
    assert result['failure_count'] == 0
    assert result['total_quotes_added'] == 1
    assert result['quote_composite_watermark'] == {
        'status': 'failed',
        'reason': 'watermark_persistence_failed',
        'error': 'watermark unavailable',
    }
    manager._generate_daily_update_report.assert_awaited_once()
