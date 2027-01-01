from __future__ import annotations

import asyncio
import json
import os
import sys
import time
import types
from dataclasses import replace
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
import pandas as pd
import pytest
import requests

from research.futures_market_data import (
    FuturesBar,
    FuturesCalendarService,
    FuturesCalendarNotice,
    FuturesContinuousMapping,
    FuturesContract,
    FuturesContractBar,
    FuturesCycleDiagnostic,
    FuturesDiagnosticsService,
    FuturesExposureMapping,
    FuturesInstrument,
    FuturesInstrumentCalendarOverride,
    FuturesManualCalendarReview,
    FuturesMasterDiscoveryCandidate,
    FuturesMasterDiscoveryGovernanceService,
    FuturesMasterGovernanceService,
    FuturesMarketDataSyncService,
    FuturesOfficialCalendarBackfillService,
    FuturesProductSpec,
    FuturesReadinessService,
    FuturesSeries,
    FuturesStorageManager,
    FuturesTradingCalendarDay,
    FuturesTradingDayGovernanceService,
    FuturesUniverseSelector,
    default_futures_registry,
    infer_contract_month,
    make_futures_contract_id,
    make_futures_instrument_id,
    make_futures_series_id,
    normalize_provider_bars,
    _metadata_with_observed_contract_lifecycle,
    _quality_flag,
    _series_lifecycle_exclusion,
    _series_lifecycle_filter,
)
from research.providers.akshare_futures import AkshareFuturesMarketDataProvider
from research.providers.official_futures_calendar import OfficialFuturesCalendarProvider
from research.providers.official_futures import (
    DceOfficialBrowserClient,
    OfficialFuturesContractBar,
    OfficialFuturesDailyProbeResult,
    OfficialFuturesMarketDataProvider,
    OfficialFuturesSourceUnavailable,
    _bar_quality_flag,
    _normalize_czce_product_title,
    _truncate_route_error_detail,
    classify_official_futures_failure,
)
from utils.config_manager import ResearchConfig, ResearchStorageConfig
from utils.proxy_patch_runtime import AkshareProxyLease


def _research_config(tmp_path):
    return ResearchConfig(
        enabled=True,
        storage=ResearchStorageConfig(db_path=str(tmp_path / "research.db")),
        modules={
            "commodity_market_data": {
                "enabled": True,
                "storage": {"database": str(tmp_path / "futures.db")},
                "diagnostics": {
                    "lookback_years": [3, 5, 10],
                    "trading_days_per_year": 10,
                    "min_observation_ratio": 0.5,
                },
                "coverage": {
                    "target_history_years": 10,
                    "max_stale_trading_days": 9999,
                },
            }
        },
        sources={"akshare": {"futures_market_data": {"daily_interface": "futures_zh_daily_sina"}}},
    )


def _scope_module_cfg():
    return {
        "trading_day_governance": {
            "enabled_exchanges": ["SHFE", "INE", "DCE", "CZCE", "GFEX"],
        },
        "universe": {
            "default_series_types": ["main_continuous"],
        },
        "registry": {
            "include_default_p0_universe": True,
            "instruments": [],
        },
        "download_scopes": [
            {
                "scope_id": "domestic_all",
                "exchanges": ["all"],
                "categories": ["all"],
                "series_types": ["main_continuous"],
            },
            {
                "scope_id": "gfex_all",
                "exchanges": ["GFEX"],
                "categories": ["all"],
                "series_types": ["main_continuous"],
            },
            {
                "scope_id": "shfe_nonferrous_precious",
                "exchanges": ["SHFE"],
                "categories": ["nonferrous", "precious_metal"],
                "series_types": ["main_continuous"],
            },
        ],
    }


def test_futures_universe_selector_resolves_all_and_named_scope():
    selector = FuturesUniverseSelector(_scope_module_cfg())

    domestic = selector.resolve(scope_id="domestic_all")
    gfex = selector.resolve(scope_id="gfex_all")

    assert domestic.status == "success"
    assert set(domestic.exchanges) == {"SHFE", "INE", "DCE", "CZCE", "GFEX"}
    assert "CNF.CU.SHFE.main" in domestic.series_ids
    assert gfex.exchanges == ["GFEX"]
    assert set(gfex.categories) == {"new_energy_material"}
    assert set(gfex.instrument_ids) == {
        "CNF.LC.GFEX",
        "CNF.PS.GFEX",
        "CNF.SI.GFEX",
    }


def test_futures_universe_selector_resolves_exchange_category_instrument_and_series_filters():
    selector = FuturesUniverseSelector(_scope_module_cfg())

    exchange_only = selector.resolve(exchanges=["INE"])
    category_only = selector.resolve(categories=["rubber"])
    instrument_only = selector.resolve(instrument_ids=["CNF.CU.SHFE"])
    series_only = selector.resolve(series_ids=["CNF.CU.SHFE.main"])
    filtered_scope = selector.resolve(scope_id="shfe_nonferrous_precious", categories=["precious_metal"])

    assert exchange_only.exchanges == ["INE"]
    assert set(exchange_only.instrument_ids) == {"CNF.LU.INE", "CNF.NR.INE", "CNF.SC.INE"}
    assert set(category_only.exchanges) == {"SHFE", "INE"}
    assert instrument_only.instrument_ids == ["CNF.CU.SHFE"]
    assert instrument_only.series_ids == ["CNF.CU.SHFE.main"]
    assert series_only.instrument_ids == ["CNF.CU.SHFE"]
    assert set(filtered_scope.categories) == {"precious_metal"}
    assert set(filtered_scope.instrument_ids) == {"CNF.AG.SHFE", "CNF.AU.SHFE"}


def test_futures_universe_selector_reports_invalid_and_empty_scopes():
    selector = FuturesUniverseSelector(_scope_module_cfg())

    invalid = selector.resolve(scope_id="missing_scope", exchanges=["BAD"], categories=["bad_category"])
    empty = selector.resolve(exchanges=["GFEX"], categories=["coal"])

    assert invalid.status == "blocked"
    assert "invalid_futures_scope:missing_scope" in invalid.blockers
    assert empty.status == "blocked"
    assert empty.blockers == ["empty_futures_download_scope"]


def test_futures_calendar_and_price_services_report_scope_blockers_before_requests(tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    storage = FuturesStorageManager(config)
    storage.initialize()

    calendar = FuturesOfficialCalendarBackfillService(storage, config, config.modules["commodity_market_data"]).run(
        scope_id="missing_scope",
        start_date="2024-06-03",
        end_date="2024-06-03",
        dry_run=True,
    )
    readiness = FuturesReadinessService(storage, config.modules["commodity_market_data"]).build(
        scope_id="missing_scope",
    )
    diagnostics = FuturesDiagnosticsService(storage, config.modules["commodity_market_data"]).refresh_all(
        scope_id="missing_scope",
    )
    price = asyncio.run(
        FuturesMarketDataSyncService(storage, config).sync(
            scope_id="missing_scope",
            start_date="2024-06-03",
            end_date="2024-06-03",
            dry_run=True,
        )
    )

    assert calendar["status"] == "blocked"
    assert readiness["status"] == "blocked"
    assert diagnostics["status"] == "blocked"
    assert price["status"] == "blocked"
    assert calendar["scope_selection"]["blockers"] == ["invalid_futures_scope:missing_scope"]
    assert readiness["scope_selection"]["blockers"] == ["invalid_futures_scope:missing_scope"]
    assert diagnostics["scope_selection"]["blockers"] == ["invalid_futures_scope:missing_scope"]
    assert price["scope_selection"]["blockers"] == ["invalid_futures_scope:missing_scope"]


def test_futures_market_data_production_repairs_missing_calendar_before_provider(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["GFEX"]},
        "akshare_futures": {"enabled": False},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()

    def fail_if_called(*args, **kwargs):
        raise AssertionError("provider should not be called when production calendar quality is estimated")

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars",
        fail_if_called,
    )
    monkeypatch.setattr(OfficialFuturesMarketDataProvider, "close", lambda self: None)

    def fake_calendar_backfill(self, **kwargs):
        assert kwargs["exchanges"] == ["GFEX"]
        assert kwargs["start_date"] == "2026-06-19"
        assert kwargs["end_date"] == "2026-06-19"
        assert kwargs["dry_run"] is False
        self.storage.upsert_trading_calendar([
            FuturesTradingCalendarDay(
                exchange="GFEX",
                    trade_date="2026-06-19",
                is_trading_day=False,
                source_profile="exchange_official_daily_probe",
                quality_flag="backfilled_verified",
            )
        ])
        return {
            "status": "success",
            "totals": {"rows_written": 1, "trading_days": 0, "closed_days": 1, "unresolved_dates": 0},
            "blockers": [],
            "warnings": [],
        }

    monkeypatch.setattr(FuturesOfficialCalendarBackfillService, "run", fake_calendar_backfill)

    result = asyncio.run(
        FuturesMarketDataSyncService(storage, config).sync(
            scope_id="gfex_all",
            start_date="2026-06-19",
            end_date="2026-06-19",
            dry_run=False,
        )
    )

    assert result["status"] == "success"
    assert result["totals"]["inserted"] == 0
    assert result["trading_day_governance"]["minimum_quality"] == "backfilled_verified"
    assert result["trading_day_governance"]["auto_official_calendar_backfill"]["attempted"] is True
    assert result["trading_day_governance"]["auto_official_calendar_backfill"]["ranges"] == [
        {"exchange": "GFEX", "start_date": "2026-06-19", "end_date": "2026-06-19"}
    ]
    assert result["trading_day_governance"]["skipped_dates_by_exchange"]["GFEX"] == ["2026-06-19"]
    assert storage.get_price_bars("CNF.SI.GFEX.main") == []
    assert not [
        row
        for row in storage.list_calendar_days(
            exchange="GFEX",
            start_date="2026-06-19",
            end_date="2026-06-19",
        )
        if row.get("quality_flag") == "estimated"
    ]


def test_futures_market_data_production_blocks_when_auto_calendar_backfill_fails(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["GFEX"]},
        "akshare_futures": {"enabled": False},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()

    def fail_if_called(*args, **kwargs):
        raise AssertionError("provider should not be called when official calendar repair fails")

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars",
        fail_if_called,
    )
    monkeypatch.setattr(OfficialFuturesMarketDataProvider, "close", lambda self: None)

    def failed_calendar_backfill(self, **kwargs):
        return {
            "status": "blocked",
            "totals": {"rows_written": 0, "trading_days": 0, "closed_days": 0, "unresolved_dates": 1},
            "blockers": ["unresolved_official_calendar_dates"],
            "warnings": [],
        }

    monkeypatch.setattr(FuturesOfficialCalendarBackfillService, "run", failed_calendar_backfill)

    result = asyncio.run(
        FuturesMarketDataSyncService(storage, config).sync(
            scope_id="gfex_all",
            start_date="2026-06-19",
            end_date="2026-06-19",
            dry_run=False,
        )
    )

    assert result["status"] == "blocked"
    assert result["totals"]["inserted"] == 0
    assert "calendar_quality_below_threshold:GFEX:missing<required:backfilled_verified" in result["reason"]
    assert "missing_calendar:GFEX:2026-06-19" in result["reason"]
    assert result["trading_day_governance"]["auto_official_calendar_backfill"]["status"] == "blocked"


def test_futures_market_data_lifecycle_gate_is_generic_not_symbol_specific():
    instrument = FuturesInstrument(
        instrument_id="CNF.X.DCE",
        symbol="X",
        name="DCE Legacy Test",
        exchange="DCE",
        category="agriculture",
        currency="CNY",
        unit="CNY/ton",
        active=True,
        metadata={
            "lifecycle": {
                "status": "inactive",
                "valid_from": "2000-06-01",
                "valid_to": "2001-03-29",
                "source": "unit_test_master_lifecycle",
            }
        },
    )
    series = FuturesSeries(
        series_id="CNF.X.DCE.main",
        instrument_id="CNF.X.DCE",
        symbol="X0",
        series_type="main_continuous",
        source_profile="akshare_futures",
        source="akshare",
        source_interface="futures_zh_daily_sina",
        currency="CNY",
        unit="CNY/ton",
        active=True,
    )

    exclusion = _series_lifecycle_exclusion(
        series,
        ["2026-06-16"],
        {"CNF.X.DCE": instrument},
    )
    in_window = _series_lifecycle_exclusion(
        series,
        ["2001-03-01"],
        {"CNF.X.DCE": instrument},
    )

    assert exclusion is not None
    assert exclusion["reason"] == "target_window_outside_instrument_lifecycle"
    assert exclusion["instrument_lifecycle"]["valid_to"] == "2001-03-29"
    assert in_window is None


def test_futures_market_data_lifecycle_filter_uses_contract_observed_window():
    instrument = FuturesInstrument(
        instrument_id="CNF.X.DCE",
        symbol="X",
        name="DCE Contract Window Test",
        exchange="DCE",
        category="agriculture",
        currency="CNY",
        unit="CNY/ton",
        active=True,
        metadata={},
    )
    series = FuturesSeries(
        series_id="CNF.X.DCE.main",
        instrument_id="CNF.X.DCE",
        symbol="X0",
        series_type="main_continuous",
        source_profile="akshare_futures",
        source="akshare",
        source_interface="futures_zh_daily_sina",
        currency="CNY",
        unit="CNY/ton",
        active=True,
    )

    filtered, lifecycle = _series_lifecycle_filter(
        series,
        ["2000-06-01", "2001-03-01", "2026-06-16"],
        {"CNF.X.DCE": instrument},
        {
            "CNF.X.DCE": {
                "valid_from": "2000-06-01",
                "valid_to": "2001-03-29",
                "source": "unit_test_contract_window",
                "contract_count": 3,
            }
        },
    )

    assert filtered == ["2000-06-01", "2001-03-01"]
    assert lifecycle is not None
    assert lifecycle["status"] == "lifecycle_clipped"
    assert lifecycle["original_target_dates"] == 3
    assert lifecycle["filtered_target_dates"] == 2
    assert lifecycle["instrument_lifecycle"]["source"] == "unit_test_contract_window"


def test_futures_market_data_lifecycle_filter_refines_open_master_lifecycle_with_contract_window():
    instrument = FuturesInstrument(
        instrument_id="CNF.TC.CZCE",
        symbol="TC",
        name="CZCE Historical Thermal Coal",
        exchange="CZCE",
        category="coal",
        currency="CNY",
        unit="CNY/ton",
        active=True,
        metadata={
            "lifecycle": {
                "status": "observed_active",
                "valid_from": "2015-10-15",
                "valid_to": None,
                "source": "master_discovery_observed_trade_dates",
                "reason": "first_observed_from_master_governance",
            }
        },
    )
    series = FuturesSeries(
        series_id="CNF.TC.CZCE.main",
        instrument_id="CNF.TC.CZCE",
        symbol="TC0",
        series_type="main_continuous",
        source_profile="exchange_official",
        source="exchange_official",
        source_interface="official_czce_future_data_daily_txt",
        currency="CNY",
        unit="CNY/ton",
        active=True,
    )

    filtered, lifecycle = _series_lifecycle_filter(
        series,
        ["2025-06-24", "2025-06-25"],
        {"CNF.TC.CZCE": instrument},
        {
            "CNF.TC.CZCE": {
                "valid_from": "2015-10-15",
                "valid_to": "2016-04-08",
                "source": "futures_contracts_observed_window",
                "contract_count": 6,
            }
        },
    )

    assert filtered == []
    assert lifecycle is not None
    assert lifecycle["status"] == "lifecycle_skip"
    assert lifecycle["instrument_lifecycle"]["valid_to"] == "2016-04-08"
    assert lifecycle["instrument_lifecycle"]["metadata_lifecycle"]["valid_to"] is None


def test_master_governance_metadata_lifecycle_uses_observed_contract_window():
    inactive_metadata = _metadata_with_observed_contract_lifecycle(
        {
            "master_discovery_id": "CZCE:TC",
            "master_discovery_first_seen_trade_date": "2015-10-15",
            "master_discovery_last_seen_trade_date": "2016-04-08",
        },
        valid_from="2015-10-15",
        valid_to="2016-04-08",
        governance_end_date="2026-06-23",
        contract_count=6,
    )
    active_metadata = _metadata_with_observed_contract_lifecycle(
        {
            "master_discovery_id": "CZCE:TA",
            "master_discovery_first_seen_trade_date": "2015-10-15",
            "master_discovery_last_seen_trade_date": "2026-06-23",
        },
        valid_from="2015-10-15",
        valid_to="2026-06-23",
        governance_end_date="2026-06-23",
        contract_count=120,
    )

    assert inactive_metadata["lifecycle"]["status"] == "observed_inactive"
    assert inactive_metadata["lifecycle"]["valid_to"] == "2016-04-08"
    assert inactive_metadata["lifecycle"]["evidence_complete_through"] == "2026-06-23"
    assert inactive_metadata["lifecycle"]["reason"] == "no_contract_rows_after_last_observed_in_governance_window"
    assert active_metadata["lifecycle"]["status"] == "observed_active"
    assert active_metadata["lifecycle"]["valid_to"] is None


def test_recent_weak_lifecycle_boundary_does_not_hide_current_target_date():
    instrument = FuturesInstrument(
        instrument_id="CNF.I.DCE",
        symbol="I",
        name="DCE Iron Ore",
        exchange="DCE",
        category="ferrous",
        currency="CNY",
        unit="CNY/ton",
        active=True,
        metadata={
            "lifecycle": {
                "status": "observed_inactive",
                "valid_from": "2026-08-17",
                "valid_to": "2026-08-20",
                "source": "futures_contracts_observed_window",
                "reason": "no_contract_rows_after_last_observed_in_governance_window",
            }
        },
    )
    series = FuturesSeries(
        series_id="CNF.I.DCE.main",
        instrument_id="CNF.I.DCE",
        symbol="I0",
        series_type="main_continuous",
        source_profile="exchange_official",
        source="exchange_official",
        source_interface="official_dce_day_quotes",
        currency="CNY",
        unit="CNY/ton",
        active=True,
    )
    target_dates = [
        "2026-08-17",
        "2026-08-18",
        "2026-08-19",
        "2026-08-20",
        "2026-08-21",
    ]

    filtered, lifecycle = _series_lifecycle_filter(
        series,
        target_dates,
        {instrument.instrument_id: instrument},
        {
            instrument.instrument_id: {
                "valid_from": "2026-08-17",
                "valid_to": "2026-08-20",
                "source": "futures_contracts_observed_window",
                "contract_count": 232,
            }
        },
    )
    complete_instrument = replace(
        instrument,
        metadata={
            "lifecycle": {
                **instrument.metadata["lifecycle"],
                "evidence_complete_through": "2026-08-21",
            }
        },
    )
    complete_filtered, complete_lifecycle = _series_lifecycle_filter(
        series,
        target_dates,
        {complete_instrument.instrument_id: complete_instrument},
    )

    assert filtered == target_dates
    assert lifecycle is not None
    assert lifecycle["status"] == "weak_lifecycle_ignored"
    assert lifecycle["filtered_target_dates"] == len(target_dates)
    assert complete_filtered == target_dates[:-1]
    assert complete_lifecycle is not None
    assert complete_lifecycle["status"] == "lifecycle_clipped"


def test_gfex_master_governance_blocks_without_verified_calendar(tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    storage = FuturesStorageManager(config)
    storage.initialize()

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        scope_id="gfex_all",
        start_date="2022-12-22",
        end_date="2022-12-22",
        dry_run=True,
    )

    assert result["status"] == "blocked"
    assert result["reason"] == "missing_verified_gfex_trading_calendar_coverage"


def test_gfex_master_governance_dry_run_discovers_without_writing(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="GFEX",
            trade_date="2022-12-22",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        assert exchange == "GFEX"
        assert trade_date == "2022-12-22"
        self._increment_metric("GFEX", "challenge_count", 1)
        self._increment_metric("GFEX", "challenge_backoff_seconds", 10)
        self._increment_metric("GFEX", "batch_pause_count", 1)
        self._increment_metric("GFEX", "batch_pause_seconds", 10)
        return [
            _official_contract_row(
                exchange="GFEX",
                trade_date="2022-12-22",
                variety="LC",
                contract="LC2301",
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        scope_id="gfex_all",
        start_date="2022-12-22",
        end_date="2022-12-22",
        dry_run=True,
    )

    assert result["status"] == "success"
    assert result["counts"]["contracts_discovered"] == 1
    assert result["counts"]["would_write_contracts"] == 1
    assert result["counts"]["contracts_written"] == 0
    assert result["counts"]["challenge_count"] == 1
    assert result["counts"]["challenge_backoff_seconds"] == 10
    assert result["counts"]["batch_pause_count"] == 1
    assert result["counts"]["batch_pause_seconds"] == 10
    assert storage.list_contracts(exchange="GFEX") == []


def test_dce_master_governance_dry_run_discovers_contracts(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "official_product_spec_enrichment": {
            "enabled": True,
            "enabled_exchanges": ["DCE"],
            "refresh_existing_on_governance_by_exchange": {"DCE": False},
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        assert exchange == "DCE"
        assert trade_date == "2026-01-02"
        self._increment_metric("DCE", "dce_proxy_lease_count", 1)
        self._increment_metric("DCE", "dce_proxy_success_count", 1)
        return [
            _official_contract_row(
                exchange="DCE",
                trade_date="2026-01-02",
                variety="I",
                contract="I2601",
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_product_specs_sync",
        lambda *args, **kwargs: pytest.fail(
            "routine DCE governance must not refresh existing product specs"
        ),
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=True,
    )

    assert result["status"] == "success"
    assert result["exchange"] == "DCE"
    assert result["calendar"]["verified_trading_days"] == 1
    assert result["counts"]["instruments"] == 9
    assert result["counts"]["contracts_discovered"] == 1
    assert result["counts"]["would_write_contracts"] == 1
    assert result["counts"]["dce_proxy_lease_count"] == 1
    assert result["counts"]["dce_proxy_success_count"] == 1
    assert result["contracts"][0]["contract_id"] == "CNF.I.DCE.I2601"
    assert storage.list_contracts(exchange="DCE") == []


def test_dce_master_governance_reprocesses_auto_promoted_unknown_varieties(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "official_product_spec_enrichment": {
            "enabled": True,
            "enabled_exchanges": ["DCE"],
            "refresh_existing_on_governance_by_exchange": {"DCE": False},
        },
        "enabled_exchanges": ["DCE"],
        "adapters": {
            "DCE": {
                "enabled": True,
                "known_products": {
                    "BZ": {
                        "category": "chemical",
                        "currency": "CNY",
                        "unit": "CNY/ton",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])
    product_spec_calls = []

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="BZ",
                contract="BZ2601",
                raw_payload={"variety": "纯苯", "contractId": "bz2601"},
            )
        ]

    def fake_fetch_exchange_product_specs_sync(self, exchange, target_symbols=None):
        product_spec_calls.append((exchange, tuple(target_symbols or ())))
        return {
            "BZ": FuturesProductSpec(
                exchange="DCE",
                symbol="BZ",
                name="纯苯",
                contract_multiplier=30,
                tick_size=1,
                source_profile="exchange_official_product_spec",
                source_interface="official_dce_contract_info",
            )
        }

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_product_specs_sync",
        fake_fetch_exchange_product_specs_sync,
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )

    assert result["status"] == "success"
    assert result["warnings"] == []
    assert result["counts"]["master_discovery_auto_promoted"] == 1
    assert result["counts"]["auto_promoted_reprocessed_varieties"] == 1
    assert result["counts"]["contracts_discovered"] == 1
    assert result["counts"]["contracts_written"] == 1
    assert product_spec_calls == [("DCE", ("BZ",))]
    assert storage.get_instrument("CNF.BZ.DCE")["unit"] == "CNY/ton"
    contract = storage.list_contracts(exchange="DCE")[0]
    assert contract["contract_id"] == "CNF.BZ.DCE.BZ2601"
    assert contract["contract_multiplier"] == 30
    assert contract["tick_size"] == 1
    assert contract["quality_flag"] == "official_daily_discovered_with_product_spec"
    assert contract["metadata"]["contract_spec_source"] == "instrument_master_governance"


def test_master_governance_dry_run_simulates_auto_promoted_unknown_varieties(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["DCE"]},
        "enabled_exchanges": ["DCE"],
        "adapters": {
            "DCE": {
                "enabled": True,
                "known_products": {
                    "BZ": {
                        "category": "chemical",
                        "currency": "CNY",
                        "unit": "CNY/ton",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        lambda self, exchange, trade_date: [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="BZ",
                contract="BZ2601",
                raw_payload={"variety": "纯苯", "contractId": "bz2601"},
            )
        ],
    )
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_product_specs_sync",
        lambda self, exchange, target_symbols=None: {
            "BZ": FuturesProductSpec(
                exchange="DCE",
                symbol="BZ",
                name="纯苯",
                contract_multiplier=30,
                tick_size=1,
                source_profile="exchange_official_product_spec",
                source_interface="official_dce_contract_info",
            )
        },
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=True,
    )

    assert result["status"] == "success"
    assert result["warnings"] == []
    assert result["counts"]["master_discovery_auto_promoted"] == 1
    assert result["counts"]["auto_promoted_reprocessed_varieties"] == 1
    assert result["counts"]["contracts_discovered"] == 1
    assert result["counts"]["would_write_contracts"] == 1
    assert result["contracts"][0]["contract_id"] == "CNF.BZ.DCE.BZ2601"
    assert storage.get_instrument("CNF.BZ.DCE") is None
    assert storage.list_contracts(exchange="DCE") == []


def test_dce_master_governance_retries_failed_trade_dates(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data"] = {
        "contract_discovery_retry": {
            "retry_passes": 1,
            "retry_pause_seconds": 0,
        }
    }
    config.modules["commodity_market_data"].update(module_cfg)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        ),
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-03",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        ),
    ])
    calls = {}

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        calls[trade_date] = calls.get(trade_date, 0) + 1
        if trade_date == "2026-01-02" and calls[trade_date] == 1:
            raise OfficialFuturesSourceUnavailable("temporary DCE browser startup failure")
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="I",
                contract="I2601",
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-03",
        dry_run=True,
    )

    assert result["status"] == "success"
    assert result["counts"]["official_request_count"] == 3
    assert result["counts"]["task_retry_passes"] == 1
    assert result["counts"]["task_retry_resolved"] == 1
    assert result["counts"]["failed_trade_dates"] == 0
    assert result["warnings"] == []
    assert calls == {"2026-01-02": 2, "2026-01-03": 1}


def test_dce_master_governance_blocks_without_writes_when_dates_remain_unresolved(
    monkeypatch,
    tmp_path,
):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data"] = {
        "contract_discovery_retry": {
            "retry_passes": 1,
            "retry_pause_seconds": 0,
        }
    }
    config.modules["commodity_market_data"].update(module_cfg)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    instrument = next(
        item for item in registry["instruments"] if item.instrument_id == "CNF.I.DCE"
    )
    instrument = replace(
        instrument,
        metadata={"sentinel": "preserve", **dict(instrument.metadata or {})},
    )
    series = next(
        item for item in registry["series"] if item.series_id == "CNF.I.DCE.main"
    )
    storage.upsert_instruments_and_series([instrument], [series])
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date=trade_date,
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
        for trade_date in ("2026-08-17", "2026-08-18", "2026-08-19")
    ])
    before_instrument = storage.get_instrument(instrument.instrument_id)
    before_series = storage.get_series(series.series_id)
    calls = {}

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        calls[trade_date] = calls.get(trade_date, 0) + 1
        if trade_date != "2026-08-17":
            raise OfficialFuturesSourceUnavailable("DCE routes exhausted")
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="I",
                contract="I2609",
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_product_specs_sync",
        lambda self, exchange, target_symbols=None: {},
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        instrument_ids=[instrument.instrument_id],
        start_date="2026-08-17",
        end_date="2026-08-19",
        dry_run=False,
    )

    assert result["status"] == "blocked"
    assert result["counts"]["official_request_count"] == 5
    assert result["counts"]["failed_trade_dates"] == 2
    assert result["counts"]["contracts_discovered"] == 1
    assert result["counts"]["contracts_written"] == 0
    assert result["blockers"] == [
        "incomplete_dce_contract_discovery:2026-08-18,2026-08-19"
    ]
    assert calls == {
        "2026-08-17": 1,
        "2026-08-18": 2,
        "2026-08-19": 2,
    }
    assert storage.get_instrument(instrument.instrument_id) == before_instrument
    assert storage.get_series(series.series_id) == before_series
    assert storage.list_contracts(exchange="DCE") == []


def test_dce_master_governance_reports_product_spec_enrichment_failure(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["DCE"]},
        "enabled_exchanges": ["DCE"],
        "adapters": {"DCE": {"enabled": True, "known_products": {}}},
    }
    config.modules["commodity_market_data"].update(module_cfg)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="I",
                contract="I2601",
            )
        ]

    def fake_fetch_exchange_product_specs_sync(self, exchange, target_symbols=None):
        raise OfficialFuturesSourceUnavailable("DCE browser session failed")

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_product_specs_sync",
        fake_fetch_exchange_product_specs_sync,
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=True,
    )

    assert result["status"] == "warning"
    assert result["counts"]["contracts_discovered"] == 1
    assert any(
        warning.get("reason") == "official_product_spec_enrichment_unavailable"
        and warning.get("exchange") == "DCE"
        and "DCE browser session failed" in warning.get("error", "")
        for warning in result["warnings"]
    )


def test_dce_master_governance_refreshes_existing_master_data(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["DCE"]},
        "enabled_exchanges": ["DCE"],
        "adapters": {"DCE": {"enabled": True, "known_products": {}}},
    }
    config.modules["commodity_market_data"].update(module_cfg)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    _seed_dce_iron_ore_master(storage)
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])
    before = storage.get_instrument("CNF.I.DCE")
    assert before["name"] == "DCE Iron Ore"
    assert before["metadata"] == {}

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="I",
                contract="I2601",
                raw_payload={"variety": "铁矿石", "contractId": "I2601"},
            )
        ]

    def fake_fetch_exchange_product_specs_sync(self, exchange, target_symbols=None):
        assert exchange == "DCE"
        return {
            "I": FuturesProductSpec(
                exchange="DCE",
                symbol="I",
                name="铁矿石",
                currency="CNY",
                contract_multiplier=100,
                tick_size=0.5,
                source_profile="exchange_official_product_spec",
                source_interface="official_dce_product_rule_page",
                source_url="https://example.test/dce/i",
                quality_flag="official_product_spec_verified",
                field_sources={
                    "name": {
                        "source_type": "official_product_rule_page",
                        "source_interface": "official_dce_product_rule_page",
                        "source_ref": "https://example.test/dce/i",
                        "quality_flag": "official_product_spec_verified",
                    },
                    "currency": {
                        "source_type": "governed_rule_metadata",
                        "source_interface": "config_master_data_discovery",
                        "quality_flag": "governed_rule_metadata",
                    },
                },
            )
        }

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_product_specs_sync",
        fake_fetch_exchange_product_specs_sync,
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )
    instrument = storage.get_instrument("CNF.I.DCE")
    series = storage.get_series("CNF.I.DCE.main")

    assert result["status"] == "success"
    assert result["counts"]["initial_instruments"] == 9
    assert result["counts"]["refreshed_instruments"] == 1
    assert result["counts"]["final_instruments"] == 9
    assert result["counts"]["contracts_written"] == 1
    assert instrument["name"] == "铁矿石"
    assert instrument["unit"] == "CNY/ton"
    assert instrument["metadata"]["master_governance_evidence"]["field_sources"]["name"]["source_type"] == (
        "official_product_rule_page"
    )
    assert series["unit"] == "CNY/ton"
    assert series["metadata"]["master_governance_refreshed_from_instrument"] == "CNF.I.DCE"


def test_dce_browser_waits_for_warmup_fetch_to_recover(monkeypatch):
    state = {"warmup_calls": 0}

    class FakePage:
        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                state["warmup_calls"] += 1
                if state["warmup_calls"] == 1:
                    return json.dumps({
                        "status": -1,
                        "ok": False,
                        "text": "TypeError: Failed to fetch",
                    })
                return json.dumps({
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True}),
                })
            assert "/dcereport/publicweb/tradepara/contractInfo" in script
            return json.dumps({
                "status": 200,
                "ok": True,
                "text": json.dumps({"success": True, "data": []}),
            })

    class FakeBrowser:
        async def get(self, url):
            return FakePage()

        def stop(self):
            return None

    async def fake_start(**kwargs):
        return FakeBrowser()

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "readiness_timeout_seconds": 1,
        "readiness_poll_seconds": 0.1,
        "retry_attempts": 1,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    try:
        payload = client.fetch_contract_info_payload()
    finally:
        client.close()

    assert payload == {"success": True, "data": []}
    assert state["warmup_calls"] == 2


def test_dce_browser_rotates_route_when_readiness_target_is_closed(monkeypatch):
    state = {"starts": 0, "leases": 0, "business_calls": 0}

    class FakePage:
        def __init__(self, route_number):
            self.route_number = route_number

        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                if self.route_number == 1:
                    raise RuntimeError("Inspected target navigated or closed [code: -32000]")
                return json.dumps({
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True}),
                })
            state["business_calls"] += 1
            return json.dumps({
                "status": 200,
                "ok": True,
                "text": json.dumps({"success": True, "data": []}),
            })

    class FakeBrowser:
        def __init__(self, route_number):
            self.route_number = route_number

        async def get(self, url):
            return FakePage(self.route_number)

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["starts"] += 1
        return FakeBrowser(state["starts"])

    class FakeForwarder:
        browser_proxy_url = "http://127.0.0.1:38123"

        def __init__(self, proxy_url, **kwargs):
            return None

        def start(self):
            return None

        def stop(self):
            return None

    def fake_lease(**kwargs):
        state["leases"] += 1
        return AkshareProxyLease(
            proxy_url="http://user:secret@proxy.example:8080",
            user_agent="proxy-agent",
        )

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr("research.providers.official_futures.acquire_akshare_proxy_lease", fake_lease)
    monkeypatch.setattr("research.providers.official_futures.DceBrowserProxyForwarder", FakeForwarder)

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "direct_attempts": 1,
        "max_proxy_leases": 1,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    try:
        payload = client.fetch_day_quotes_payload("2026-08-19")
    finally:
        client.close()

    assert payload == {"success": True, "data": []}
    assert state == {"starts": 2, "leases": 1, "business_calls": 1}


def test_dce_browser_retries_navigation_after_412_challenge_on_same_route(monkeypatch):
    state = {"starts": 0, "leases": 0, "warmup_calls": 0, "business_calls": 0}

    class FakePage:
        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                state["warmup_calls"] += 1
                if state["warmup_calls"] == 1:
                    return json.dumps({
                        "status": 412,
                        "ok": False,
                        "text": "<html><title>Precondition Failed</title></html>",
                    })
                if state["warmup_calls"] == 2:
                    raise RuntimeError("Inspected target navigated or closed [code: -32000]")
                return json.dumps({
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True}),
                })
            state["business_calls"] += 1
            return json.dumps({
                "status": 200,
                "ok": True,
                "text": json.dumps({"success": True, "data": []}),
            })

    class FakeBrowser:
        async def get(self, url):
            return FakePage()

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["starts"] += 1
        return FakeBrowser()

    def fake_lease(**kwargs):
        state["leases"] += 1
        raise AssertionError("should stay on the same route after post-412 navigation")

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr("research.providers.official_futures.acquire_akshare_proxy_lease", fake_lease)

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "readiness_timeout_seconds": 2,
        "readiness_poll_seconds": 0.1,
        "direct_attempts": 1,
        "max_proxy_leases": 1,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    try:
        payload = client.fetch_day_quotes_payload("2027-01-01")
    finally:
        client.close()

    assert payload == {"success": True, "data": []}
    assert state == {"starts": 1, "leases": 0, "warmup_calls": 3, "business_calls": 1}


def test_dce_browser_rotates_route_after_repeated_navigation_errors_post_412(monkeypatch):
    state = {"starts": 0, "leases": 0, "route1_warmups": 0, "business_calls": 0}

    class FakePage:
        def __init__(self, route_number):
            self.route_number = route_number

        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                if self.route_number == 1:
                    state["route1_warmups"] += 1
                    if state["route1_warmups"] == 1:
                        return json.dumps({
                            "status": 412,
                            "ok": False,
                            "text": "<html><title>Precondition Failed</title></html>",
                        })
                    raise RuntimeError("Inspected target navigated or closed [code: -32000]")
                return json.dumps({
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True}),
                })
            state["business_calls"] += 1
            return json.dumps({
                "status": 200,
                "ok": True,
                "text": json.dumps({"success": True, "data": []}),
            })

    class FakeBrowser:
        def __init__(self, route_number):
            self.route_number = route_number

        async def get(self, url):
            return FakePage(self.route_number)

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["starts"] += 1
        return FakeBrowser(state["starts"])

    class FakeForwarder:
        browser_proxy_url = "http://127.0.0.1:38123"

        def __init__(self, proxy_url, **kwargs):
            return None

        def start(self):
            return None

        def stop(self):
            return None

    def fake_lease(**kwargs):
        state["leases"] += 1
        return AkshareProxyLease(
            proxy_url="http://user:secret@proxy.example:8080",
            user_agent="proxy-agent",
        )

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr("research.providers.official_futures.acquire_akshare_proxy_lease", fake_lease)
    monkeypatch.setattr("research.providers.official_futures.DceBrowserProxyForwarder", FakeForwarder)

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "readiness_timeout_seconds": 2,
        "readiness_poll_seconds": 0.1,
        "direct_attempts": 1,
        "max_proxy_leases": 1,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    try:
        payload = client.fetch_day_quotes_payload("2027-01-01")
    finally:
        client.close()

    assert payload == {"success": True, "data": []}
    # Route 1: 1st call returns 412, then 2 retries fail with nav error, 3rd nav error rotates route.
    assert state == {"starts": 2, "leases": 1, "route1_warmups": 4, "business_calls": 1}


def test_dce_browser_restarts_session_after_in_page_fetch_failure(monkeypatch):
    state = {"starts": 0, "requested_api_calls": 0}

    class FakePage:
        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                return json.dumps({
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True}),
                })
            assert "/dcereport/publicweb/tradepara/contractInfo" in script
            state["requested_api_calls"] += 1
            if state["requested_api_calls"] == 1:
                return json.dumps({
                    "status": -1,
                    "ok": False,
                    "text": "TypeError: Failed to fetch",
                })
            return json.dumps({
                "status": 200,
                "ok": True,
                "text": json.dumps({"success": True, "data": [{"varietyOrder": "I"}]}),
            })

    class FakeBrowser:
        def __init__(self):
            self.stopped = False

        async def get(self, url):
            return FakePage()

        def stop(self):
            self.stopped = True

    async def fake_start(**kwargs):
        state["starts"] += 1
        return FakeBrowser()

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "direct_attempts": 2,
        "retry_attempts": 2,
        "retry_backoff_seconds": 0,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    try:
        payload = client.fetch_contract_info_payload()
    finally:
        client.close()

    assert payload == {"success": True, "data": [{"varietyOrder": "I"}]}
    assert state["starts"] == 2
    assert state["requested_api_calls"] == 2


def test_dce_http_412_is_classified_as_non_retryable_anti_bot_challenge():
    classification = classify_official_futures_failure(
        "official DCE /dcereport/publicweb/dailystat/dayQuotes request failed: "
        "HTTP 412: <html><head><title>Precondition Failed</title></head></html>"
    )

    assert classification.category == "dce_anti_bot_challenge"
    assert classification.is_retryable is False
    assert classification.suspected_local_ip_risk_control is False


def test_dce_routes_exhausted_with_nested_timeout_is_non_retryable():
    classification = classify_official_futures_failure(
        "official DCE anti-bot challenge routes exhausted after bounded "
        "browser/proxy attempts; last_error=browser operation timed out"
    )

    assert classification.category == "dce_anti_bot_challenge"
    assert classification.is_retryable is False
    assert classification.suspected_local_ip_risk_control is True


def test_dce_proxy_407_classification_redacts_upstream_credentials():
    classification = classify_official_futures_failure(
        "official DCE request failed: HTTP 407 proxy authorization expired, "
        "userpass SECRET-USER:SECRET-PASSWORD, client ip 192.0.2.1"
    )

    assert classification.category == "dce_proxy_authorization_expired"
    assert classification.is_retryable is False
    assert classification.evidence["raw"] == (
        "official DCE proxy authorization expired: HTTP 407"
    )


def test_dce_route_error_summary_fallback_keeps_sanitized_detail():
    exc = OfficialFuturesSourceUnavailable(
        "browser session failed: RuntimeError: dial "
        "http://user:secret@proxy.example:8080 refused"
    )

    summary = DceOfficialBrowserClient._safe_route_error_summary(exc)

    assert summary.startswith("OfficialFuturesSourceUnavailable route failure: ")
    assert "secret" not in summary
    assert "***:***@proxy.example:8080" in summary


def test_dce_route_error_summary_fallback_truncates_long_detail():
    exc = OfficialFuturesSourceUnavailable("browser session failed: " + "x" * 400)

    summary = DceOfficialBrowserClient._safe_route_error_summary(exc)

    prefix = "OfficialFuturesSourceUnavailable route failure: "
    assert len(summary) <= len(prefix) + 160
    assert summary.endswith("...")


def test_dce_route_error_summary_fallback_without_detail_keeps_type_only():
    summary = DceOfficialBrowserClient._safe_route_error_summary(asyncio.TimeoutError())

    assert summary == "TimeoutError route failure"


def test_dce_route_error_detail_sanitizes_and_collapses_whitespace():
    detail = _truncate_route_error_detail(
        "browser session failed\n  http://user:secret@proxy.example:8080\n",
        limit=300,
    )

    assert "secret" not in detail
    assert "***:***@proxy.example:8080" in detail
    assert "\n" not in detail


def test_dce_http_412_is_not_relabelled_as_no_report(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    provider = OfficialFuturesMarketDataProvider(config)

    class FakeDceClient:
        def fetch_day_quotes_payload(self, trade_date):
            raise OfficialFuturesSourceUnavailable(
                "official DCE /dcereport/publicweb/dailystat/dayQuotes anti-bot challenge: "
                "HTTP 412: Precondition Failed"
            )

    monkeypatch.setattr(provider, "_get_dce_browser_client", lambda: FakeDceClient())

    with requests.Session() as session:
        with pytest.raises(OfficialFuturesSourceUnavailable) as exc_info:
            provider._request_exchange_payload(session, "DCE", "2026-06-17")

    assert "anti-bot challenge" in str(exc_info.value)
    assert "no report" not in str(exc_info.value)


def test_dce_sync_entries_use_provider_owned_worker_thread(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["DCE"],
            "dce_browser": {"enabled": True},
        }
    }
    provider = OfficialFuturesMarketDataProvider(config)
    worker_names = []

    def record_worker():
        import threading

        worker_names.append(threading.current_thread().name)

    def fake_fetch(exchange, trade_date, mode):
        record_worker()
        return []

    def fake_probe(exchange, trade_date):
        record_worker()
        return OfficialFuturesDailyProbeResult(
            exchange=exchange,
            trade_date=trade_date,
            status="trading",
            is_trading_day=True,
            row_count=1,
            source_interface="fixture",
            evidence_url="https://official.example/dce",
            parser_version="fixture.v1",
        )

    def fake_specs(exchange, target_symbols=None):
        record_worker()
        return {}

    monkeypatch.setattr(provider, "_fetch_exchange_contract_bars_sync", fake_fetch)
    monkeypatch.setattr(provider, "_probe_exchange_trading_day", fake_probe)
    monkeypatch.setattr(provider, "_fetch_exchange_product_specs_sync", fake_specs)
    try:
        assert provider.fetch_exchange_contract_bars_sync("DCE", "2026-08-20") == []
        assert provider.probe_exchange_trading_day("DCE", "2026-08-20").is_trading_day is True
        assert provider.fetch_exchange_product_specs_sync("DCE") == {}
    finally:
        provider.close()

    assert len(worker_names) == 3
    assert all(name.startswith("dce-official-provider") for name in worker_names)


def test_dce_browser_412_restarts_with_clean_session(monkeypatch):
    state = {"starts": 0, "warmup_calls": 0, "requested_api_calls": 0}

    class FakePage:
        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                state["warmup_calls"] += 1
                return json.dumps({
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True}),
                })
            state["requested_api_calls"] += 1
            if state["requested_api_calls"] > 1:
                return json.dumps({
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True, "data": []}),
                })
            return json.dumps({
                "status": 412,
                "ok": False,
                "text": "<html><title>Precondition Failed</title></html>",
            })

    class FakeBrowser:
        async def get(self, url):
            return FakePage()

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["starts"] += 1
        return FakeBrowser()

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "direct_attempts": 2,
        "retry_attempts": 3,
        "retry_backoff_seconds": 0,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    try:
        payload = client.fetch_day_quotes_payload("2026-06-17")
    finally:
        client.close()

    assert payload == {"success": True, "data": []}
    assert state["starts"] == 2
    assert state["warmup_calls"] == 2
    assert state["requested_api_calls"] == 2


def test_dce_browser_warmup_412_waits_until_challenge_is_ready(monkeypatch):
    state = {"warmup_calls": 0, "requested_api_calls": 0}

    class FakePage:
        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                state["warmup_calls"] += 1
                if state["warmup_calls"] > 1:
                    return json.dumps({
                        "status": 200,
                        "ok": True,
                        "text": json.dumps({"success": True}),
                    })
                return json.dumps({
                    "status": 412,
                    "ok": False,
                    "text": "<html><title>Precondition Failed</title></html>",
                })
            state["requested_api_calls"] += 1
            return json.dumps({
                "status": 200,
                "ok": True,
                "text": json.dumps({"success": True, "data": []}),
            })

    class FakeBrowser:
        async def get(self, url):
            return FakePage()

        def stop(self):
            return None

    async def fake_start(**kwargs):
        return FakeBrowser()

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "readiness_timeout_seconds": 1,
        "readiness_poll_seconds": 0.1,
        "retry_attempts": 3,
        "retry_backoff_seconds": 0,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    try:
        payload = client.fetch_day_quotes_payload("2026-06-17")
    finally:
        client.close()

    assert payload == {"success": True, "data": []}
    assert state["warmup_calls"] == 2
    assert state["requested_api_calls"] == 1


def test_dce_browser_warmup_412_fails_after_readiness_timeout(monkeypatch):
    state = {"warmup_calls": 0, "requested_api_calls": 0}

    class FakePage:
        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                state["warmup_calls"] += 1
                return json.dumps({
                    "status": 412,
                    "ok": False,
                    "text": "<html><title>Precondition Failed</title></html>",
                })
            state["requested_api_calls"] += 1
            return json.dumps({"status": 200, "ok": True, "text": "{}"})

    class FakeBrowser:
        async def get(self, url):
            return FakePage()

        def stop(self):
            return None

    async def fake_start(**kwargs):
        return FakeBrowser()

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "readiness_timeout_seconds": 0,
        "retry_attempts": 3,
        "retry_backoff_seconds": 0,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    try:
        with pytest.raises(
            OfficialFuturesSourceUnavailable,
            match="browser challenge did not become ready",
        ):
            client.fetch_day_quotes_payload("2026-06-17")
    finally:
        client.close()

    assert state["warmup_calls"] == 1
    assert state["requested_api_calls"] == 0


def test_dce_browser_rotates_to_proxy_after_business_request_412_and_reuses_session(monkeypatch):
    state = {"starts": 0, "warmups": 0, "business_calls": 0, "leases": 0}
    metrics = {}
    forwarders = []

    class FakePage:
        def __init__(self, route_number):
            self.route_number = route_number

        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                state["warmups"] += 1
                if self.route_number == 1:
                    return json.dumps(
                        {"status": 412, "ok": False, "text": "Precondition Failed"}
                    )
                return json.dumps(
                    {"status": 200, "ok": True, "text": json.dumps({"success": True})}
                )
            state["business_calls"] += 1
            if self.route_number == 2 and state["business_calls"] == 1:
                return json.dumps(
                    {"status": 412, "ok": False, "text": "Precondition Failed"}
                )
            return json.dumps(
                {
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True, "data": []}),
                }
            )

    class FakeBrowser:
        def __init__(self, route_number):
            self.route_number = route_number

        async def get(self, url):
            return FakePage(self.route_number)

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["starts"] += 1
        if state["starts"] == 2:
            assert any(arg.startswith("--proxy-server=http://127.0.0.1:") for arg in kwargs["browser_args"])
        return FakeBrowser(state["starts"])

    class FakeForwarder:
        def __init__(self, proxy_url, **kwargs):
            assert "proxy-secret" in proxy_url
            self.browser_proxy_url = "http://127.0.0.1:38123"
            self.stopped = False
            forwarders.append(self)

        def start(self):
            return None

        def stop(self):
            self.stopped = True

    def fake_lease(**kwargs):
        state["leases"] += 1
        return AkshareProxyLease(
            proxy_url="http://proxy-user:proxy-secret@proxy.example:8080",
            user_agent="proxy-agent",
        )

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr("research.providers.official_futures.acquire_akshare_proxy_lease", fake_lease)
    monkeypatch.setattr("research.providers.official_futures.DceBrowserProxyForwarder", FakeForwarder)

    client = DceOfficialBrowserClient(
        {
            "settle_seconds": 0,
            "readiness_timeout_seconds": 0,
            "readiness_poll_seconds": 0.01,
            "business_readiness_timeout_seconds": 1,
            "direct_attempts": 1,
            "max_proxy_leases": 2,
            "retry_backoff_seconds": 0,
            "browser_executable_path": "/tmp/fake-chrome",
        }
    )
    client.set_metric_callback(
        lambda key, value: metrics.__setitem__(key, metrics.get(key, 0) + value)
    )
    try:
        assert client.fetch_day_quotes_payload("2026-08-18")["success"] is True
        assert client.fetch_day_quotes_payload("2026-08-19")["success"] is True
    finally:
        client.close()

    assert state == {"starts": 2, "warmups": 2, "business_calls": 3, "leases": 1}
    assert metrics["challenge_count"] == 2
    assert metrics["dce_proxy_lease_count"] == 1
    assert metrics["dce_proxy_success_count"] == 1
    assert forwarders[0].stopped is True


def test_dce_browser_refreshes_validated_proxy_before_acquiring_another_lease(monkeypatch):
    state = {"starts": 0, "proxy_gets": 0, "business_calls": 0, "leases": 0}

    class FakePage:
        def __init__(self, route_number):
            self.route_number = route_number

        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                status = 412 if self.route_number == 1 else 200
                return json.dumps(
                    {
                        "status": status,
                        "ok": status == 200,
                        "text": json.dumps({"success": True}) if status == 200 else "Precondition Failed",
                    }
                )
            state["business_calls"] += 1
            if state["business_calls"] == 2:
                return json.dumps(
                    {"status": -1, "ok": False, "text": "TypeError: Failed to fetch"}
                )
            return json.dumps(
                {
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True, "data": []}),
                }
            )

    class FakeBrowser:
        def __init__(self, route_number):
            self.route_number = route_number

        async def get(self, url):
            if self.route_number == 2:
                state["proxy_gets"] += 1
            return FakePage(self.route_number)

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["starts"] += 1
        return FakeBrowser(state["starts"])

    class FakeForwarder:
        browser_proxy_url = "http://127.0.0.1:38123"

        def __init__(self, proxy_url, **kwargs):
            return None

        def start(self):
            return None

        def stop(self):
            return None

    def fake_lease(**kwargs):
        state["leases"] += 1
        return AkshareProxyLease(
            proxy_url="http://user:secret@proxy.example:8080",
            user_agent="proxy-agent",
        )

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr("research.providers.official_futures.acquire_akshare_proxy_lease", fake_lease)
    monkeypatch.setattr("research.providers.official_futures.DceBrowserProxyForwarder", FakeForwarder)

    client = DceOfficialBrowserClient(
        {
            "settle_seconds": 0,
            "readiness_timeout_seconds": 0,
            "business_readiness_timeout_seconds": 0,
            "direct_attempts": 1,
            "max_proxy_leases": 1,
            "max_total_proxy_leases": 2,
            "session_request_retry_attempts": 1,
            "browser_executable_path": "/tmp/fake-chrome",
        }
    )
    try:
        assert client.fetch_day_quotes_payload("2026-08-17")["success"] is True
        assert client.fetch_day_quotes_payload("2026-08-18")["success"] is True
    finally:
        client.close()

    assert state == {"starts": 2, "proxy_gets": 2, "business_calls": 3, "leases": 1}


def test_dce_browser_opens_fresh_proxy_recovery_cycle_with_run_wide_cap(monkeypatch):
    state = {"starts": 0, "business_calls": {}, "leases": 0}

    class FakePage:
        def __init__(self, route_number):
            self.route_number = route_number

        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                status = 412 if self.route_number == 1 else 200
                return json.dumps(
                    {
                        "status": status,
                        "ok": status == 200,
                        "text": json.dumps({"success": True}) if status == 200 else "Precondition Failed",
                    }
                )
            calls = state["business_calls"].get(self.route_number, 0) + 1
            state["business_calls"][self.route_number] = calls
            if calls > 1:
                return json.dumps(
                    {"status": -1, "ok": False, "text": "TypeError: Failed to fetch"}
                )
            return json.dumps(
                {
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True, "data": []}),
                }
            )

    class FakeBrowser:
        def __init__(self, route_number):
            self.route_number = route_number

        async def get(self, url):
            return FakePage(self.route_number)

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["starts"] += 1
        return FakeBrowser(state["starts"])

    class FakeForwarder:
        browser_proxy_url = "http://127.0.0.1:38123"

        def __init__(self, proxy_url, **kwargs):
            return None

        def start(self):
            return None

        def stop(self):
            return None

    def fake_lease(**kwargs):
        state["leases"] += 1
        return AkshareProxyLease(
            proxy_url=f"http://user:secret-{state['leases']}@proxy.example:8080",
            user_agent="proxy-agent",
        )

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr("research.providers.official_futures.acquire_akshare_proxy_lease", fake_lease)
    monkeypatch.setattr("research.providers.official_futures.DceBrowserProxyForwarder", FakeForwarder)

    client = DceOfficialBrowserClient(
        {
            "settle_seconds": 0,
            "readiness_timeout_seconds": 0,
            "business_readiness_timeout_seconds": 0,
            "direct_attempts": 1,
            "max_proxy_leases": 1,
            "max_total_proxy_leases": 2,
            "session_request_retry_attempts": 1,
            "browser_executable_path": "/tmp/fake-chrome",
        }
    )
    try:
        assert client.fetch_day_quotes_payload("2026-08-17")["success"] is True
        assert client.fetch_day_quotes_payload("2026-08-18")["success"] is True
        with pytest.raises(OfficialFuturesSourceUnavailable, match="routes exhausted"):
            client.fetch_day_quotes_payload("2026-08-19")
    finally:
        client.close()

    assert state["leases"] == 2
    assert state["starts"] == 3


def test_dce_browser_rotates_expired_proxy_without_logging_credentials(
    monkeypatch,
    caplog,
):
    state = {"starts": 0, "leases": 0}
    secret = "EXPIRED-USER:EXPIRED-PASSWORD"

    class FakePage:
        def __init__(self, route_number):
            self.route_number = route_number

        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                if self.route_number == 1:
                    return json.dumps(
                        {"status": 412, "ok": False, "text": "Precondition Failed"}
                    )
                if self.route_number == 2:
                    return json.dumps(
                        {
                            "status": 407,
                            "ok": False,
                            "text": (
                                "proxy authorization expired, authorization is out of time, "
                                f"userpass {secret}, client ip 192.0.2.1"
                            ),
                        }
                    )
            return json.dumps(
                {
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True, "data": []}),
                }
            )

    class FakeBrowser:
        def __init__(self, route_number):
            self.route_number = route_number

        async def get(self, url):
            return FakePage(self.route_number)

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["starts"] += 1
        return FakeBrowser(state["starts"])

    class FakeForwarder:
        browser_proxy_url = "http://127.0.0.1:38123"

        def __init__(self, proxy_url, **kwargs):
            return None

        def start(self):
            return None

        def stop(self):
            return None

    def fake_lease(**kwargs):
        state["leases"] += 1
        return AkshareProxyLease(
            proxy_url=f"http://user:secret-{state['leases']}@proxy.example:8080",
            user_agent="proxy-agent",
        )

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr("research.providers.official_futures.acquire_akshare_proxy_lease", fake_lease)
    monkeypatch.setattr("research.providers.official_futures.DceBrowserProxyForwarder", FakeForwarder)
    caplog.set_level("INFO", logger="research.providers.official_futures")

    client = DceOfficialBrowserClient(
        {
            "settle_seconds": 0,
            "readiness_timeout_seconds": 0,
            "business_readiness_timeout_seconds": 0,
            "direct_attempts": 1,
            "max_proxy_leases": 2,
            "max_total_proxy_leases": 2,
            "browser_executable_path": "/tmp/fake-chrome",
        }
    )
    try:
        assert client.fetch_day_quotes_payload("2026-08-19")["success"] is True
    finally:
        client.close()

    assert state == {"starts": 3, "leases": 2}
    assert secret not in caplog.text
    assert "192.0.2.1" not in caplog.text


@pytest.mark.parametrize(
    ("route_failure_text", "expected_metric"),
    [
        ("ip expired", "dce_proxy_expired_count"),
        ("request too frequent", "dce_route_rate_limit_count"),
    ],
)
def test_dce_browser_rotates_expired_or_throttled_validated_proxy_immediately(
    monkeypatch,
    route_failure_text,
    expected_metric,
):
    state = {"starts": 0, "leases": 0, "route_gets": {}, "business_calls": {}}
    metrics = {}

    class FakePage:
        def __init__(self, route_number):
            self.route_number = route_number

        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                status = 412 if self.route_number == 1 else 200
                return json.dumps({
                    "status": status,
                    "ok": status == 200,
                    "text": json.dumps({"success": True}) if status == 200 else "Precondition Failed",
                })
            calls = state["business_calls"].get(self.route_number, 0) + 1
            state["business_calls"][self.route_number] = calls
            if self.route_number == 2 and calls == 2:
                return json.dumps({"status": 403, "ok": False, "text": route_failure_text})
            return json.dumps({
                "status": 200,
                "ok": True,
                "text": json.dumps({"success": True, "data": []}),
            })

    class FakeBrowser:
        def __init__(self, route_number):
            self.route_number = route_number

        async def get(self, url):
            state["route_gets"][self.route_number] = (
                state["route_gets"].get(self.route_number, 0) + 1
            )
            return FakePage(self.route_number)

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["starts"] += 1
        return FakeBrowser(state["starts"])

    class FakeForwarder:
        browser_proxy_url = "http://127.0.0.1:38123"

        def __init__(self, proxy_url, **kwargs):
            return None

        def start(self):
            return None

        def stop(self):
            return None

    def fake_lease(**kwargs):
        state["leases"] += 1
        return AkshareProxyLease(
            proxy_url=f"http://user:secret-{state['leases']}@proxy.example:8080",
            user_agent="proxy-agent",
        )

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr("research.providers.official_futures.acquire_akshare_proxy_lease", fake_lease)
    monkeypatch.setattr("research.providers.official_futures.DceBrowserProxyForwarder", FakeForwarder)

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "readiness_timeout_seconds": 0,
        "business_readiness_timeout_seconds": 0,
        "direct_attempts": 1,
        "max_proxy_leases": 2,
        "max_total_proxy_leases": 2,
        "session_request_retry_attempts": 1,
        "business_request_interval_seconds": 0,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    client.set_metric_callback(
        lambda key, value: metrics.__setitem__(key, metrics.get(key, 0) + value)
    )
    try:
        assert client.fetch_day_quotes_payload("2026-08-20")["success"] is True
        assert client.fetch_day_quotes_payload("2026-08-21")["success"] is True
    finally:
        client.close()

    assert state["starts"] == 3
    assert state["leases"] == 2
    assert state["route_gets"][2] == 1
    assert metrics[expected_metric] == 1
    assert metrics["dce_proxy_rotation_count"] == 1


def test_dce_browser_circuit_breaks_after_bounded_proxy_routes_without_leaking_credentials(monkeypatch):
    state = {"starts": 0, "leases": 0, "evaluations": 0}
    metrics = {}

    class FakePage:
        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            state["evaluations"] += 1
            if "/dcereport/publicweb/maxTradeDate" in script:
                return json.dumps(
                    {"status": 200, "ok": True, "text": json.dumps({"success": True})}
                )
            return json.dumps({"status": 412, "ok": False, "text": "Precondition Failed"})

    class FakeBrowser:
        async def get(self, url):
            return FakePage()

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["starts"] += 1
        return FakeBrowser()

    class FakeForwarder:
        browser_proxy_url = "http://127.0.0.1:39123"

        def __init__(self, proxy_url, **kwargs):
            return None

        def start(self):
            return None

        def stop(self):
            return None

    def fake_lease(**kwargs):
        state["leases"] += 1
        return AkshareProxyLease(
            proxy_url=f"http://user:secret-{state['leases']}@proxy.example:8080",
            user_agent="proxy-agent",
        )

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr("research.providers.official_futures.acquire_akshare_proxy_lease", fake_lease)
    monkeypatch.setattr("research.providers.official_futures.DceBrowserProxyForwarder", FakeForwarder)

    client = DceOfficialBrowserClient(
        {
            "settle_seconds": 0,
            "direct_attempts": 1,
            "max_proxy_leases": 2,
            "retry_backoff_seconds": 0,
            "browser_executable_path": "/tmp/fake-chrome",
        }
    )
    client.set_metric_callback(
        lambda key, value: metrics.__setitem__(key, metrics.get(key, 0) + value)
    )
    try:
        with pytest.raises(OfficialFuturesSourceUnavailable) as first_error:
            client.fetch_day_quotes_payload("2026-08-18")
        evaluations_after_first = state["evaluations"]
        with pytest.raises(OfficialFuturesSourceUnavailable) as second_error:
            client.fetch_day_quotes_payload("2026-08-19")
    finally:
        client.close()

    assert state["starts"] == 3
    assert state["leases"] == 2
    assert state["evaluations"] == evaluations_after_first
    assert "secret-" not in str(first_error.value)
    assert "secret-" not in str(second_error.value)
    assert metrics["dce_circuit_break_count"] == 1
    assert metrics["dce_circuit_break_hit_count"] == 1


def test_dce_browser_evaluation_timeout_is_hard_bounded_and_opens_circuit(monkeypatch):
    metrics = {}

    class FakePage:
        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            await asyncio.sleep(10)

    class FakeBrowser:
        async def get(self, url):
            return FakePage()

        def stop(self):
            return None

    async def fake_start(**kwargs):
        return FakeBrowser()

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)

    client = DceOfficialBrowserClient(
        {
            "settle_seconds": 0,
            "readiness_timeout_seconds": 0.1,
            "evaluate_timeout_seconds": 5,
            "direct_attempts": 1,
            "max_proxy_leases": 0,
            "browser_executable_path": "/tmp/fake-chrome",
        }
    )
    client.set_metric_callback(
        lambda key, value: metrics.__setitem__(key, metrics.get(key, 0) + value)
    )
    started = time.monotonic()
    try:
        with pytest.raises(OfficialFuturesSourceUnavailable, match="timed out"):
            client.fetch_day_quotes_payload("2026-08-19")
    finally:
        client.close()

    assert time.monotonic() - started < 1
    assert metrics["dce_browser_timeout_count"] == 1
    assert metrics["dce_circuit_break_count"] == 1


def test_dce_browser_start_failure_reclaims_leaked_processes_and_retries(monkeypatch):
    state = {"start_calls": 0, "start_dirs": [], "kill_calls": []}

    class FakePage:
        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            return json.dumps({
                "status": 200,
                "ok": True,
                "text": json.dumps({"success": True, "data": []}),
            })

    class FakeBrowser:
        async def get(self, url):
            return FakePage()

        def stop(self):
            return None

    async def fake_start(**kwargs):
        state["start_calls"] += 1
        state["start_dirs"].append(kwargs.get("user_data_dir"))
        if state["start_calls"] <= 2:
            raise Exception("Failed to connect to browser")
        return FakeBrowser()

    def fake_kill(user_data_dir):
        state["kill_calls"].append(user_data_dir)
        return 3

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr(
        "research.providers.nodriver_session.kill_browser_processes_for_user_data_dir",
        fake_kill,
    )

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "readiness_timeout_seconds": 0.1,
        "retry_backoff_seconds": 0,
        "browser_start_retry_attempts": 2,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    try:
        payload = client.fetch_day_quotes_payload("2026-10-21")
    finally:
        client.close()

    assert payload == {"success": True, "data": []}
    assert state["start_calls"] == 3
    # each failed attempt reclaims its own leaked profile dir before retry
    assert state["kill_calls"][:2] == state["start_dirs"][:2]
    # a unique user-data-dir is assigned per attempt
    assert len(set(state["start_dirs"])) == 3
    # stop() sweeps the active session dir as a straggler guard
    assert state["kill_calls"][2] == state["start_dirs"][2]


def test_dce_browser_start_failure_raises_after_retries_exhausted(monkeypatch):
    state = {"start_calls": 0, "kill_calls": []}

    async def fake_start(**kwargs):
        state["start_calls"] += 1
        raise Exception("Failed to connect to browser")

    def fake_kill(user_data_dir):
        state["kill_calls"].append(user_data_dir)
        return 5

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)
    monkeypatch.setattr(
        "research.providers.nodriver_session.kill_browser_processes_for_user_data_dir",
        fake_kill,
    )

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "readiness_timeout_seconds": 0.1,
        "retry_backoff_seconds": 0,
        "browser_start_retry_attempts": 2,
        "browser_executable_path": "/tmp/fake-chrome",
    })
    try:
        with pytest.raises(
            OfficialFuturesSourceUnavailable,
            match="browser session failed",
        ):
            client.fetch_day_quotes_payload("2026-10-21")
    finally:
        client.close()

    assert state["start_calls"] == 3
    assert len(state["kill_calls"]) == 3


def test_non_dce_product_page_browser_fallback_does_not_use_dce_readiness(monkeypatch, tmp_path):
    provider = OfficialFuturesMarketDataProvider(_research_config(tmp_path))
    calls = []

    class FakeProductPageBrowser:
        def fetch_unprotected_page_html(self, url):
            calls.append(url)
            return "<html><body>official product rules</body></html>"

    monkeypatch.setattr(
        provider,
        "_get_product_page_browser_client",
        lambda: FakeProductPageBrowser(),
    )
    monkeypatch.setattr(
        provider,
        "_get_dce_browser_client",
        lambda: pytest.fail("non-DCE product fallback must not initialize DCE readiness"),
    )

    html = provider._fetch_product_rule_page_via_browser_if_supported(
        "INE",
        "https://www.ine.cn/products/sc/",
        "SC",
    )

    assert "official product rules" in html
    assert calls == ["https://www.ine.cn/products/sc/"]


def test_dce_browser_page_html_waits_out_transient_challenge_shell(monkeypatch):
    class FakePage:
        def __init__(self):
            self.calls = 0
            self.sleeps = []

        async def sleep(self, seconds):
            self.sleeps.append(seconds)

        async def evaluate(self, script, return_by_value=False):
            self.calls += 1
            if self.calls == 1:
                return "<html><script>var $_ts='x';</script><script src='/B5sapuOTxHIB/a.js'></script></html>"
            return "<html><body>上市品种 棉纱期货</body></html>"

    class FakeBrowser:
        def __init__(self):
            self.page = FakePage()

        async def get(self, url):
            return self.page

    async def fake_ensure_started(self):
        self._browser = FakeBrowser()

    monkeypatch.setattr(DceOfficialBrowserClient, "_ensure_started", fake_ensure_started)

    client = DceOfficialBrowserClient({
        "settle_seconds": 0,
        "page_settle_seconds": 0,
        "page_challenge_settle_seconds": 0,
        "page_challenge_poll_attempts": 2,
        "retry_attempts": 1,
        "browser_executable_path": "/tmp/fake-chrome",
    })

    html = asyncio.run(client._page_html("https://www.czce.com.cn/"))

    assert "上市品种" in html


def test_dce_browser_client_rejects_direct_call_inside_running_event_loop(monkeypatch):
    class FakePage:
        async def sleep(self, seconds):
            return None

        async def evaluate(self, script, await_promise=False, return_by_value=False):
            if "/dcereport/publicweb/maxTradeDate" in script:
                return json.dumps({
                    "status": 200,
                    "ok": True,
                    "text": json.dumps({"success": True}),
                })
            assert "/dcereport/publicweb/dailystat/dayQuotes" in script
            return json.dumps({
                "status": 200,
                "ok": True,
                "text": json.dumps({"success": True, "data": []}),
            })

    class FakeBrowser:
        async def get(self, url):
            return FakePage()

        def stop(self):
            return None

    async def fake_start(**kwargs):
        return FakeBrowser()

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=fake_start))
    monkeypatch.setattr(DceOfficialBrowserClient, "_start_virtual_display_if_needed", lambda self: None)

    async def run_inside_loop():
        client = DceOfficialBrowserClient({
            "settle_seconds": 0,
            "retry_attempts": 1,
            "browser_executable_path": "/tmp/fake-chrome",
        })
        with pytest.raises(OfficialFuturesSourceUnavailable, match="worker thread"):
            client.fetch_day_quotes_payload("2026-06-17")
        client.close()

    asyncio.run(run_inside_loop())


def test_master_governance_uses_provider_supported_exchanges(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"]},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="SHFE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        assert exchange == "SHFE"
        assert trade_date == "2026-01-02"
        return [
            _official_contract_row(
                exchange="SHFE",
                trade_date="2026-01-02",
                variety="CU",
                contract="CU2601",
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["SHFE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=True,
    )

    assert result["status"] == "success"
    assert result["exchange"] == "SHFE"
    assert result["counts"]["contracts_discovered"] == 1
    assert result["contracts"][0]["contract_id"] == "CNF.CU.SHFE.CU2601"


def test_gfex_master_governance_write_upserts_contracts(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="GFEX",
            trade_date="2022-12-22",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="LC",
                contract="LC2301",
            ),
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="SI",
                contract="SI2301",
            ),
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        scope_id="gfex_all",
        start_date="2022-12-22",
        end_date="2022-12-22",
        dry_run=False,
    )
    contracts = storage.list_contracts(exchange="GFEX")

    assert result["status"] == "success"
    assert result["counts"]["contracts_discovered"] == 2
    assert result["counts"]["contracts_written"] == 2
    assert {item["instrument_id"] for item in contracts} == {"CNF.LC.GFEX", "CNF.SI.GFEX"}
    assert {item["contract_month"] for item in contracts} == {"2023-01"}
    assert all(item["quality_flag"] == "official_daily_discovered_partial" for item in contracts)


def test_gfex_master_governance_discovers_platinum_and_palladium_candidates(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="GFEX",
            trade_date="2025-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="LC",
                contract="LC2506",
            ),
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="PT",
                contract="PT2506",
            ),
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="PD",
                contract="PD2506",
            ),
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        scope_id="gfex_all",
        start_date="2025-01-02",
        end_date="2025-01-02",
        dry_run=True,
    )

    assert result["status"] == "success"
    assert result["warnings"] == []
    assert result["counts"]["contracts_discovered"] == 3
    assert result["counts"]["master_discovery_candidates"] == 2
    assert result["counts"]["master_discovery_auto_promoted"] == 2
    assert result["counts"]["auto_promoted_reprocessed_varieties"] == 2
    assert {item["instrument_id"] for item in result["contracts"]} == {
        "CNF.LC.GFEX",
        "CNF.PD.GFEX",
        "CNF.PT.GFEX",
    }


def test_futures_master_discovery_storage_idempotency_and_conflict(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()

    first = FuturesMasterDiscoveryCandidate(
        discovery_id="GFEX:XY",
        exchange="GFEX",
        variety_symbol="XY",
        candidate_instrument_id="CNF.XY.GFEX",
        candidate_series_id="CNF.XY.GFEX.main",
        candidate_name="GFEX Test Product",
        candidate_category="new_energy_material",
        candidate_unit="CNY/ton",
        first_seen_trade_date="2026-01-02",
        last_seen_trade_date="2026-01-02",
        observed_contracts=["XY2601"],
        evidence={"source_profile": "fixture"},
        confidence_score=0.95,
        quality_flag="discovered_verified",
        review_status="none",
    )
    second = FuturesMasterDiscoveryCandidate(
        **{
            **first.__dict__,
            "last_seen_trade_date": "2026-01-03",
            "observed_contracts": ["XY2602"],
        }
    )
    conflicting = FuturesMasterDiscoveryCandidate(
        **{
            **first.__dict__,
            "candidate_unit": "CNY/kg",
            "last_seen_trade_date": "2026-01-04",
            "observed_contracts": ["XY2603"],
        }
    )

    assert storage.upsert_master_discoveries([first]) == 1
    assert storage.upsert_master_discoveries([second]) == 1
    row = storage.list_master_discoveries(exchange="GFEX", variety_symbol="XY")[0]
    assert row["first_seen_trade_date"] == "2026-01-02"
    assert row["last_seen_trade_date"] == "2026-01-03"
    assert row["observed_contracts"] == ["XY2601", "XY2602"]

    storage.upsert_master_discoveries([conflicting])
    conflict = storage.list_master_discoveries(exchange="GFEX", variety_symbol="XY")[0]
    assert conflict["quality_flag"] == "conflict"
    assert conflict["review_status"] == "pending"
    assert "candidate_unit" in conflict["evidence"]["conflict_fields"]


def test_futures_master_discovery_governance_auto_promotes_dce_high_confidence(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "enabled_exchanges": ["DCE"],
        "adapters": {
            "DCE": {
                "enabled": True,
                "known_products": {
                    "XY": {
                        "name": "DCE Test Product",
                        "category": "chemical",
                        "currency": "CNY",
                        "unit": "CNY/ton",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="XY",
                contract="XY2601",
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterDiscoveryGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )

    assert result["status"] == "success"
    assert result["counts"]["candidates_discovered"] == 1
    assert result["counts"]["candidates_written"] == 1
    assert result["counts"]["auto_promoted"] == 1
    assert storage.get_instrument("CNF.XY.DCE")["symbol"] == "XY"
    assert storage.get_series("CNF.XY.DCE.main")["instrument_id"] == "CNF.XY.DCE"


def test_futures_master_discovery_uses_official_daily_name_without_promoting(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "enabled_exchanges": ["DCE"],
        "adapters": {"DCE": {"enabled": True, "known_products": {}}},
    }
    config.modules["commodity_market_data"].update(module_cfg)
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="BZ",
                contract="BZ2601",
                raw_payload={"variety": "纯苯", "contractId": "bz2601"},
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterDiscoveryGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )
    row = storage.list_master_discoveries(exchange="DCE", variety_symbol="BZ")[0]

    assert result["status"] == "warning"
    assert result["counts"]["candidates_discovered"] == 1
    assert result["counts"]["pending_review"] == 1
    assert result["counts"]["auto_promoted"] == 0
    assert row["candidate_name"] == "纯苯"
    assert row["candidate_unit"] == ""
    assert row["quality_flag"] == "discovered_unverified"
    assert row["review_status"] == "pending"
    assert storage.get_instrument("CNF.BZ.DCE") is None


def test_futures_master_discovery_enriches_dce_official_product_specs_without_guessing(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["DCE"]},
        "enabled_exchanges": ["DCE"],
        "adapters": {"DCE": {"enabled": True, "known_products": {}}},
    }
    config.modules["commodity_market_data"].update(module_cfg)
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="BZ",
                contract="BZ2601",
                raw_payload={"variety": "纯苯", "contractId": "bz2601"},
            )
        ]

    def fake_fetch_exchange_product_specs_sync(self, exchange, target_symbols=None):
        return {
            "BZ": FuturesProductSpec(
                exchange="DCE",
                symbol="BZ",
                name="纯苯",
                contract_multiplier=5,
                tick_size=1,
                source_profile="exchange_official_product_spec",
                source_interface="official_dce_contract_info",
                evidence={"source_limitations": ["quote_unit_not_available"]},
            )
        }

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_product_specs_sync",
        fake_fetch_exchange_product_specs_sync,
    )

    result = FuturesMasterDiscoveryGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )
    row = storage.list_master_discoveries(exchange="DCE", variety_symbol="BZ")[0]

    assert result["status"] == "warning"
    assert result["counts"]["candidates_discovered"] == 1
    assert result["counts"]["pending_review"] == 1
    assert result["counts"]["auto_promoted"] == 0
    assert row["candidate_name"] == "纯苯"
    assert row["contract_multiplier"] == 5
    assert row["tick_size"] == 1
    assert row["candidate_unit"] == ""
    assert row["evidence"]["enrichment_status"] == "official_product_spec_partial"
    assert storage.get_instrument("CNF.BZ.DCE") is None


def test_futures_master_discovery_uses_daily_name_when_known_product_lacks_name(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "official_product_spec_enrichment": {"enabled": False},
        "enabled_exchanges": ["DCE"],
        "adapters": {
            "DCE": {
                "enabled": True,
                "known_products": {
                    "BZ": {
                        "category": "chemical",
                        "currency": "CNY",
                        "unit": "CNY/ton",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="BZ",
                contract="BZ2601",
                raw_payload={"variety": "纯苯", "contractId": "BZ2601"},
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterDiscoveryGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )
    row = storage.list_master_discoveries(exchange="DCE", variety_symbol="BZ")[0]
    instrument = storage.get_instrument("CNF.BZ.DCE")

    assert result["status"] == "success"
    assert result["counts"]["pending_review"] == 0
    assert result["counts"]["auto_promoted"] == 1
    assert row["candidate_name"] == "纯苯"
    assert row["evidence"]["name_source"] == "official_daily_rows"
    assert row["evidence"]["missing_required_fields"] == []
    assert row["evidence"]["field_sources"]["name"]["source_type"] == "official_daily_rows"
    assert row["evidence"]["field_sources"]["category"]["source_type"] == "governed_rule_metadata"
    assert row["evidence"]["field_sources"]["unit"]["source_type"] == "governed_rule_metadata"
    assert instrument["name"] == "纯苯"


def test_futures_master_discovery_promotes_dce_when_product_spec_and_rule_metadata_complete(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["DCE"]},
        "enabled_exchanges": ["DCE"],
        "adapters": {
            "DCE": {
                "enabled": True,
                "known_products": {
                    "BZ": {
                        "category": "chemical",
                        "currency": "CNY",
                        "unit": "CNY/ton",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="BZ",
                contract="BZ2601",
                raw_payload={"variety": "纯苯", "contractId": "bz2601"},
            )
        ]

    def fake_fetch_exchange_product_specs_sync(self, exchange, target_symbols=None):
        return {
            "BZ": FuturesProductSpec(
                exchange="DCE",
                symbol="BZ",
                name="纯苯",
                contract_multiplier=30,
                tick_size=1,
                source_profile="exchange_official_product_spec",
                source_interface="official_dce_contract_info",
            )
        }

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_product_specs_sync",
        fake_fetch_exchange_product_specs_sync,
    )

    result = FuturesMasterDiscoveryGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )
    row = storage.list_master_discoveries(exchange="DCE", variety_symbol="BZ")[0]
    instrument = storage.get_instrument("CNF.BZ.DCE")

    assert result["status"] == "success"
    assert result["counts"]["pending_review"] == 0
    assert result["counts"]["auto_promoted"] == 1
    assert row["candidate_name"] == "纯苯"
    assert row["candidate_category"] == "chemical"
    assert row["candidate_unit"] == "CNY/ton"
    assert row["evidence"]["missing_required_fields"] == []
    assert row["evidence"]["field_sources"]["name"]["source_type"] == "official_product_spec"
    assert row["evidence"]["field_sources"]["category"]["source_type"] == "governed_rule_metadata"
    assert row["evidence"]["field_sources"]["unit"]["source_type"] == "governed_rule_metadata"
    assert row["contract_multiplier"] == 30
    assert row["tick_size"] == 1
    assert row["quality_flag"] == "promoted"
    assert row["review_status"] == "auto_promoted"
    assert instrument["symbol"] == "BZ"
    assert storage.get_series("CNF.BZ.DCE.main")["instrument_id"] == "CNF.BZ.DCE"


def test_gfex_governed_product_specs_use_common_enrichment_contract(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["GFEX"]},
        "enabled_exchanges": ["GFEX"],
        "adapters": {
            "GFEX": {
                "enabled": True,
                "known_products": {
                    "ZZ": {
                        "name": "GFEX Test Product",
                        "category": "test_category",
                        "currency": "CNY",
                        "unit": "CNY/ton",
                        "source_url": "GFEX governed test rule",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "_fetch_gfex_product_page_specs",
        lambda self, target_symbols=None: {},
    )

    specs = OfficialFuturesMarketDataProvider(config).fetch_exchange_product_specs_sync("GFEX")

    assert set(specs) == {"ZZ"}
    assert specs["ZZ"].name == "GFEX Test Product"
    assert specs["ZZ"].category == "test_category"
    assert specs["ZZ"].unit == "CNY/ton"
    assert specs["ZZ"].source_profile == "governed_product_rule_metadata"
    assert specs["ZZ"].field_sources["name"]["source_type"] == "governed_rule_metadata"
    assert specs["ZZ"].field_sources["unit"]["source_ref"] == "GFEX governed test rule"


def test_gfex_official_product_page_specs_merge_with_governed_category(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["GFEX"]},
        "enabled_exchanges": ["GFEX"],
        "adapters": {
            "GFEX": {
                "enabled": True,
                "product_rule_pages": {"PT": "http://www.gfex.com.cn/gfex/sspzb/sspz.shtml"},
                "known_products": {
                    "PT": {
                        "name": "GFEX Platinum",
                        "category": "precious_metal",
                        "currency": "CNY",
                        "unit": "CNY/gram",
                        "source_url": "GFEX governed platinum rule",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    html = """
    <html>
      <head><meta name="ColumnName" content="铂" /></head>
      <body>
        <table>
          <tr><td>交易品种</td><td>铂</td></tr>
          <tr><td>交易单位</td><td>1000克/手</td></tr>
          <tr><td>报价单位</td><td>元（人民币）/克</td></tr>
          <tr><td>最小变动价位</td><td>0.2元/克</td></tr>
          <tr><td>交易代码</td><td>PT</td></tr>
        </table>
      </body>
    </html>
    """

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "_request_gfex_product_rule_page",
        lambda self, session, url, symbol: html if symbol == "PT" else (_ for _ in ()).throw(
            OfficialFuturesSourceUnavailable("not part of test")
        ),
    )

    specs = OfficialFuturesMarketDataProvider(config).fetch_exchange_product_specs_sync("GFEX")
    spec = specs["PT"]

    assert spec.name == "铂"
    assert spec.category == "precious_metal"
    assert spec.currency == "CNY"
    assert spec.unit == "CNY/gram"
    assert spec.contract_multiplier == 1000
    assert spec.tick_size == 0.2
    assert spec.field_sources["name"]["source_type"] == "official_product_rule_page"
    assert spec.field_sources["unit"]["source_type"] == "official_product_rule_page"
    assert spec.field_sources["category"]["source_type"] == "governed_rule_metadata"


def test_gfex_product_page_category_rule_classifies_lithium_hydroxide(tmp_path):
    provider = OfficialFuturesMarketDataProvider(_research_config(tmp_path))
    html = """
    <html>
      <body>
        <table>
          <tr><td>交易品种</td><td>氢氧化锂</td></tr>
          <tr><td>交易单位</td><td>1吨/手</td></tr>
          <tr><td>报价单位</td><td>元（人民币）/吨</td></tr>
          <tr><td>最小变动价位</td><td>20元/吨</td></tr>
          <tr><td>交易代码</td><td>LI</td></tr>
        </table>
      </body>
    </html>
    """

    spec = provider._parse_gfex_product_page_html(
        html,
        symbol="LI",
        source_url="http://www.gfex.com.cn/gfex/sspzli/sspz.shtml",
        adapter_cfg={"category_rules": {"new_energy_material": ["氢氧化锂", "li"]}},
    )

    assert spec.symbol == "LI"
    assert spec.name == "氢氧化锂"
    assert spec.category == "new_energy_material"
    assert spec.unit == "CNY/ton"
    assert spec.contract_multiplier == 1
    assert spec.tick_size == 20
    assert spec.field_sources["category"]["source_type"] == "governed_rule_metadata"


def test_gfex_official_product_page_specs_auto_discovers_listed_product_page(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["GFEX"]},
        "enabled_exchanges": ["GFEX"],
        "adapters": {
            "GFEX": {
                "enabled": True,
                "listed_products_page": "http://www.gfex.com.cn/gfex/sspzb/sspz.shtml",
                "product_rule_pages": {},
                "known_products": {
                    "ZZ": {
                        "name": "GFEX Test Product",
                        "category": "test_category",
                        "currency": "CNY",
                        "unit": "CNY/ton",
                        "source_url": "GFEX governed test rule",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    listing_html = """
    <html>
      <body>
        <dl class="sspz">
          <dd><a href="/gfex/zz/sspz.shtml" target="_self" title="测试品种">测试品种</a></dd>
        </dl>
      </body>
    </html>
    """
    product_html = """
    <html>
      <body>
        <table>
          <tr><td>交易品种</td><td>测试品种</td></tr>
          <tr><td>交易单位</td><td>10吨/手</td></tr>
          <tr><td>报价单位</td><td>元/吨</td></tr>
          <tr><td>最小变动价位</td><td>1元/吨</td></tr>
          <tr><td>交易代码</td><td>ZZ</td></tr>
        </table>
      </body>
    </html>
    """

    def fake_request(self, session, url, symbol):
        if symbol == "listed_products":
            return listing_html
        if str(url).endswith("/gfex/zz/sspz.shtml"):
            return product_html
        raise OfficialFuturesSourceUnavailable(f"unexpected url={url} symbol={symbol}")

    monkeypatch.setattr(OfficialFuturesMarketDataProvider, "_request_gfex_product_rule_page", fake_request)

    specs = OfficialFuturesMarketDataProvider(config).fetch_exchange_product_specs_sync(
        "GFEX",
        target_symbols=["ZZ"],
    )
    spec = specs["ZZ"]

    assert spec.name == "测试品种"
    assert spec.category == "test_category"
    assert spec.currency == "CNY"
    assert spec.unit == "CNY/ton"
    assert spec.contract_multiplier == 10
    assert spec.tick_size == 1
    assert spec.source_url == "http://www.gfex.com.cn/gfex/zz/sspz.shtml"
    assert spec.field_sources["name"]["source_type"] == "official_product_rule_page"
    assert spec.field_sources["category"]["source_type"] == "governed_rule_metadata"


def test_dce_official_product_page_specs_merge_with_governed_category(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["DCE"]},
        "enabled_exchanges": ["DCE"],
        "adapters": {
            "DCE": {
                "enabled": True,
                "product_rule_pages": {},
                "known_products": {
                    "BZ": {
                        "name": "DCE Benzene",
                        "category": "chemical",
                        "currency": "CNY",
                        "unit": "CNY/barrel",
                        "source_url": "DCE governed benzene rule",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    home_html = """
    <html>
      <body>
        <a href="http://www.dce.com.cn/dce/channel/list/7000020.html">纯苯期货/期权</a>
      </body>
    </html>
    """
    product_html = """
    <html>
      <body>
        <table>
          <tr><td>交易品种</td><td>纯苯</td></tr>
          <tr><td>交易单位</td><td>30吨/手</td></tr>
          <tr><td>报价单位</td><td>元/吨</td></tr>
          <tr><td>最小变动价位</td><td>1元/吨</td></tr>
          <tr><td>交易代码</td><td>BZ</td></tr>
        </table>
      </body>
    </html>
    """

    class FakeDceBrowserClient:
        def fetch_contract_info_payload(self):
            return {
                "success": True,
                "data": [
                    {
                        "contractId": "BZ2601",
                        "varietyOrder": "BZ",
                        "variety": "纯苯",
                        "unit": "30",
                        "tick": "1",
                    }
                ],
            }

        def fetch_page_html(self, url):
            if str(url).rstrip("/") == "http://www.dce.com.cn":
                return home_html
            return product_html

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "_get_dce_browser_client",
        lambda self: FakeDceBrowserClient(),
    )

    specs = OfficialFuturesMarketDataProvider(config).fetch_exchange_product_specs_sync("DCE", target_symbols=["BZ"])
    spec = specs["BZ"]

    assert spec.name == "纯苯"
    assert spec.category == "chemical"
    assert spec.currency == "CNY"
    assert spec.unit == "CNY/ton"
    assert spec.contract_multiplier == 30
    assert spec.tick_size == 1
    assert spec.field_sources["name"]["source_type"] == "official_product_rule_page"
    assert spec.field_sources["unit"]["source_type"] == "official_product_rule_page"
    assert spec.field_sources["category"]["source_type"] == "governed_rule_metadata"


@pytest.mark.parametrize(
    "exchange,listing_url,listing_html,product_html,target_symbol,expected_name,expected_unit,expected_multiplier,expected_tick,category_rules",
    [
        (
            "SHFE",
            "https://www.shfe.com.cn/products/futures/metal/",
            '<a href="/products/futures/metal/nonferrousmetal/zz_f/">测试铜</a>',
            """
            <html><script>
              let pageList = [{
                "Product": "测试铜",
                "ContractSize": "5吨/手",
                "PriceQuotation": "元（人民币）/吨",
                "MinimumPriceFluctuation": "10元/吨",
                "ContractSymbol": "ZZ",
                "ListingExchange": "上海期货交易所"
              }]
            </script></html>
            """,
            "ZZ",
            "测试铜",
            "CNY/ton",
            5,
            10,
            {"nonferrous": ["铜", "/metal/"]},
        ),
        (
            "INE",
            "https://www.ine.cn/products/",
            '<a href="/products/futures/energyandchemical/zz_f/">测试原油</a>',
            """
            <html><script>
              let pageList = [{
                "Product": "测试原油",
                "ContractSize": "1000桶/手",
                "PriceQuotation": "元（人民币）/桶",
                "MinimumPriceFluctuation": "0.1元/桶",
                "ContractSymbol": "ZZ",
                "ListingExchange": "上海国际能源交易中心"
              }]
            </script></html>
            """,
            "ZZ",
            "测试原油",
            "CNY/barrel",
            1000,
            0.1,
            {"energy": ["原油", "/energy/"]},
        ),
    ],
)
def test_remaining_exchange_product_page_specs_use_common_adapter(
    monkeypatch,
    tmp_path,
    exchange,
    listing_url,
    listing_html,
    product_html,
    target_symbol,
    expected_name,
    expected_unit,
    expected_multiplier,
    expected_tick,
    category_rules,
):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": [exchange]},
        "enabled_exchanges": [exchange],
        "adapters": {
            exchange: {
                "enabled": True,
                "listed_products_page": listing_url,
                "product_rule_pages": {},
                "category_rules": category_rules,
                "known_products": {},
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)

    def fake_request(self, session, request_exchange, url, symbol):
        assert request_exchange == exchange
        if symbol == "listed_products":
            return listing_html
        return product_html

    monkeypatch.setattr(OfficialFuturesMarketDataProvider, "_request_exchange_product_rule_page", fake_request)

    specs = OfficialFuturesMarketDataProvider(config).fetch_exchange_product_specs_sync(
        exchange,
        target_symbols=[target_symbol],
    )
    spec = specs[target_symbol]

    assert spec.exchange == exchange
    assert spec.name == expected_name
    assert spec.unit == expected_unit
    assert spec.contract_multiplier == expected_multiplier
    assert spec.tick_size == expected_tick
    assert spec.category
    assert spec.field_sources["name"]["source_type"] == "official_product_rule_page"
    assert spec.field_sources["unit"]["source_type"] == "official_product_rule_page"
    assert spec.field_sources["category"]["source_type"] == "governed_rule_metadata"


def test_product_specs_merge_governed_name_when_official_name_is_low_quality(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["INE"]},
        "enabled_exchanges": ["INE"],
        "adapters": {
            "INE": {
                "enabled": True,
                "listed_products_page": "https://www.ine.cn/products/",
                "product_rule_pages": {},
                "category_rules": {"energy": ["集运指数", "欧线", "ec"]},
                "known_products": {
                    "EC": {
                        "name": "集运指数（欧线）",
                        "category": "energy",
                        "currency": "CNY",
                        "unit": "index_point",
                        "source_url": "INE governed EC test rule",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    listing_html = '<a href="/products/futures/index_f/ec_f/">集运指数（欧线）</a>'
    product_html = """
    <html><script>
      let pageList = [{
        "Product": "物",
        "Underlying": "集运指数（欧线）",
        "ContractMultiplier": "50元/点",
        "PriceQuotation": "指数点",
        "MinimumPriceFluctuation": "0.1点",
        "ContractSymbol": "EC",
        "ListingExchange": "上海国际能源交易中心"
      }]
    </script></html>
    """

    def fake_request(self, session, request_exchange, url, symbol):
        assert request_exchange == "INE"
        if symbol == "listed_products":
            return listing_html
        return product_html

    monkeypatch.setattr(OfficialFuturesMarketDataProvider, "_request_exchange_product_rule_page", fake_request)

    specs = OfficialFuturesMarketDataProvider(config).fetch_exchange_product_specs_sync(
        "INE",
        target_symbols=["EC"],
    )
    spec = specs["EC"]

    assert spec.name == "集运指数（欧线）"
    assert spec.category == "energy"
    assert spec.currency == "CNY"
    assert spec.unit == "index_point"
    assert spec.contract_multiplier == 50
    assert spec.tick_size == 0.1
    assert spec.field_sources["name"]["source_type"] == "official_product_rule_page"
    assert spec.field_sources["unit"]["source_type"] == "official_product_rule_page"
    assert spec.field_sources["contract_multiplier"]["source_type"] == "official_product_rule_page"


def test_czce_product_specs_use_official_reference_data_xml(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["CZCE"]},
        "enabled_exchanges": ["CZCE"],
        "adapters": {
            "CZCE": {
                "enabled": True,
                "listed_products_page": "https://www.czce.com.cn/",
                "product_rule_pages": {},
                "category_rules": {"chemical": ["纯碱", "sa"]},
                "known_products": {},
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)

    xml = """<?xml version="1.0" encoding="UTF-8" ?>
    <Contracts>
      <Contract>
        <Name>纯碱期货</Name>
        <CtrCd>SA607</CtrCd>
        <PrdCd>SA</PrdCd>
        <PrdTp>期货</PrdTp>
        <TrdCcyCd>CNY</TrdCcyCd>
        <ClrngCcyCd>CNY</ClrngCcyCd>
        <TckSz>1.00元/吨</TckSz>
        <TckVal>20.00元</TckVal>
        <CtrSz>20吨/手</CtrSz>
        <MsrmntUnt>吨</MsrmntUnt>
      </Contract>
    </Contracts>
    """

    class FakeResponse:
        status_code = 200
        text = xml

        def raise_for_status(self):
            return None

    monkeypatch.setattr("research.providers.official_futures.request_get", lambda *args, **kwargs: FakeResponse())

    specs = OfficialFuturesMarketDataProvider(config).fetch_exchange_product_specs_sync(
        "CZCE",
        target_symbols=["SA"],
    )
    spec = specs["SA"]

    assert spec.exchange == "CZCE"
    assert spec.name == "纯碱"
    assert spec.category == "chemical"
    assert spec.currency == "CNY"
    assert spec.unit == "CNY/ton"
    assert spec.contract_multiplier == 20
    assert spec.tick_size == 1
    assert spec.source_interface == "official_czce_reference_data_xml"
    assert spec.field_sources["name"]["source_type"] == "official_reference_data_xml"
    assert spec.field_sources["category"]["source_type"] == "governed_rule_metadata"


def test_czce_product_specs_merge_official_listing_page_with_reference_xml(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["CZCE"]},
        "enabled_exchanges": ["CZCE"],
        "adapters": {
            "CZCE": {
                "enabled": True,
                "listed_products_page": "https://www.czce.com.cn/",
                "product_rule_pages": {},
                "category_rules": {"chemical": ["短纤", "涤纶短纤"]},
                "known_products": {},
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)

    xml = """<?xml version="1.0" encoding="UTF-8" ?>
    <Contracts>
      <Contract>
        <Name>涤纶短纤期货</Name>
        <CtrCd>PF607</CtrCd>
        <PrdCd>PF</PrdCd>
        <PrdTp>期货</PrdTp>
        <TrdCcyCd>CNY</TrdCcyCd>
        <ClrngCcyCd>CNY</ClrngCcyCd>
        <TckSz>2.00元/吨</TckSz>
        <CtrSz>5吨/手</CtrSz>
        <MsrmntUnt>吨</MsrmntUnt>
      </Contract>
    </Contracts>
    """
    listing_html = """
    <html><body>
      <div>上市品种</div>
      <a href="/cn/sspz/dxqh/H077002025index_1.htm">短纤期货/期权</a>
    </body></html>
    """

    class FakeResponse:
        status_code = 200
        text = xml

        def raise_for_status(self):
            return None

    def fake_request(self, session, request_exchange, url, symbol):
        assert request_exchange == "CZCE"
        assert symbol == "listed_products"
        return listing_html

    monkeypatch.setattr("research.providers.official_futures.request_get", lambda *args, **kwargs: FakeResponse())
    monkeypatch.setattr(OfficialFuturesMarketDataProvider, "_request_exchange_product_rule_page", fake_request)

    specs = OfficialFuturesMarketDataProvider(config).fetch_exchange_product_specs_sync(
        "CZCE",
        target_symbols=["PF"],
    )
    spec = specs["PF"]

    assert spec.name == "涤纶短纤"
    assert spec.category == "chemical"
    assert spec.unit == "CNY/ton"
    assert spec.contract_multiplier == 5
    assert spec.tick_size == 2
    assert spec.source_interface == "official_czce_reference_data_xml"
    assert spec.evidence["listed_product_url"].endswith("/cn/sspz/dxqh/H077002025index_1.htm")
    assert spec.field_sources["name"]["source_type"] == "official_reference_data_xml"


def test_czce_product_title_aliases_match_official_listing_titles_to_reference_names():
    assert _normalize_czce_product_title("玻璃期货/期权") == "平板玻璃"
    assert _normalize_czce_product_title("白糖期货/期权") == "白砂糖"
    assert _normalize_czce_product_title("PTA期货/期权") == "精对苯二甲酸"
    assert _normalize_czce_product_title("瓶片期货/期权") == "瓶级聚酯切片"


def test_gfex_master_discovery_auto_promotes_from_common_product_spec(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": ["GFEX"]},
        "enabled_exchanges": ["GFEX"],
        "adapters": {
            "GFEX": {
                "enabled": True,
                "known_products": {
                    "ZZ": {
                        "name": "GFEX Test Product",
                        "category": "test_category",
                        "currency": "CNY",
                        "unit": "CNY/ton",
                        "source_url": "GFEX governed test rule",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "_fetch_gfex_product_page_specs",
        lambda self, target_symbols=None: {},
    )
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="GFEX",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="ZZ",
                contract="ZZ2601",
                raw_payload={"variety": "测试品种", "varietyOrder": "ZZ", "delivMonth": "2601"},
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterDiscoveryGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["GFEX"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )
    row = storage.list_master_discoveries(exchange="GFEX", variety_symbol="ZZ")[0]
    instrument = storage.get_instrument("CNF.ZZ.GFEX")

    assert result["status"] == "success"
    assert result["counts"]["auto_promoted"] == 1
    assert row["evidence"]["missing_required_fields"] == []
    assert row["evidence"]["field_sources"]["name"]["source_type"] == "governed_rule_metadata"
    assert instrument["name"] == "GFEX Test Product"


@pytest.mark.parametrize(
    "exchange,symbol,contract,name,category,unit,source_interface",
    [
        ("SHFE", "ZZ", "ZZ2601", "测试铜", "nonferrous", "CNY/ton", "official_shfe_product_page"),
        ("INE", "ZZ", "ZZ2601", "测试原油", "energy", "CNY/barrel", "official_ine_product_page"),
        ("CZCE", "ZZ", "ZZ2601", "测试纯碱", "chemical", "CNY/ton", "official_czce_reference_data_xml"),
    ],
)
def test_remaining_exchanges_auto_promote_unknown_product_from_product_spec(
    monkeypatch,
    tmp_path,
    exchange,
    symbol,
    contract,
    name,
    category,
    unit,
    source_interface,
):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "official_product_spec_enrichment": {"enabled": True, "enabled_exchanges": [exchange]},
        "enabled_exchanges": [exchange],
        "adapters": {
            exchange: {
                "enabled": True,
                "known_products": {},
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange=exchange,
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, request_exchange, trade_date):
        assert request_exchange == exchange
        return [
            _official_contract_row(
                exchange=request_exchange,
                trade_date=trade_date,
                variety=symbol,
                contract=contract,
                raw_payload={"variety": name, "contractId": contract},
            )
        ]

    def fake_fetch_exchange_product_specs_sync(self, request_exchange, target_symbols=None):
        assert request_exchange == exchange
        assert target_symbols is None or symbol in set(target_symbols)
        return {
            symbol: FuturesProductSpec(
                exchange=exchange,
                symbol=symbol,
                name=name,
                category=category,
                currency="CNY",
                unit=unit,
                contract_multiplier=10,
                tick_size=1,
                source_profile="exchange_official_product_spec",
                source_interface=source_interface,
                source_url="https://example.test/product-spec",
                field_sources={
                    "name": {"source_type": "official_product_rule_page"},
                    "category": {"source_type": "governed_rule_metadata"},
                    "currency": {"source_type": "official_product_rule_page"},
                    "unit": {"source_type": "official_product_rule_page"},
                },
            )
        }

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )
    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_product_specs_sync",
        fake_fetch_exchange_product_specs_sync,
    )

    result = FuturesMasterDiscoveryGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=[exchange],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )

    row = storage.list_master_discoveries(exchange=exchange, variety_symbol=symbol)[0]
    instrument = storage.get_instrument(f"CNF.{symbol}.{exchange}")

    assert result["status"] == "success"
    assert result["counts"]["auto_promoted"] == 1
    assert row["evidence"]["missing_required_fields"] == []
    assert row["evidence"]["field_sources"]["unit"]["source_type"] == "official_product_rule_page"
    assert instrument["name"] == name
    assert instrument["unit"] == unit


def test_futures_master_discovery_preserves_legacy_product_lineage(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    module_cfg = _scope_module_cfg()
    module_cfg["master_data_discovery"] = {
        "enabled": True,
        "auto_promote_high_confidence": True,
        "official_product_spec_enrichment": {"enabled": False},
        "enabled_exchanges": ["DCE"],
        "adapters": {
            "DCE": {
                "enabled": True,
                "known_products": {
                    "S": {
                        "name": "大豆",
                        "category": "agriculture",
                        "currency": "CNY",
                        "unit": "CNY/ton",
                        "legacy_product": True,
                        "legacy_product_name": "old yellow soybean",
                        "successor_family": ["CNF.A.DCE", "CNF.B.DCE"],
                        "primary_chronological_successor": "CNF.A.DCE",
                        "oilseed_import_soybean_successor": "CNF.B.DCE",
                        "lineage_note": "legacy soybean split into A and B successor families",
                    }
                },
            }
        },
    }
    config.modules["commodity_market_data"].update(module_cfg)
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="DCE",
            trade_date="2002-07-01",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="S",
                contract="S0209",
                raw_payload={"variety": "大豆", "contractId": "S0209"},
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterDiscoveryGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2002-07-01",
        end_date="2002-07-01",
        dry_run=False,
    )
    instrument = storage.get_instrument("CNF.S.DCE")
    metadata = instrument["metadata"]
    lineage = metadata["master_discovery_evidence"]["product_lineage"]
    lifecycle = metadata["lifecycle"]

    assert result["status"] == "success"
    assert result["counts"]["auto_promoted"] == 1
    assert instrument["name"] == "大豆"
    assert lifecycle["status"] == "legacy_inactive"
    assert lifecycle["valid_from"] == "2002-07-01"
    assert lifecycle["valid_to"] == "2002-07-01"
    assert lineage["legacy_product"] is True
    assert lineage["successor_family"] == ["CNF.A.DCE", "CNF.B.DCE"]
    assert lineage["primary_chronological_successor"] == "CNF.A.DCE"
    assert lineage["oilseed_import_soybean_successor"] == "CNF.B.DCE"


def test_futures_master_discovery_pending_review_blocks_readiness_warning(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="GFEX",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="ZZ",
                contract="ZZ2601",
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterDiscoveryGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        scope_id="gfex_all",
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )
    readiness = FuturesReadinessService(storage, config.modules["commodity_market_data"]).build(scope_id="gfex_all")

    assert result["status"] == "warning"
    assert result["counts"]["pending_review"] == 1
    assert storage.list_master_discoveries(exchange="GFEX", variety_symbol="ZZ")[0]["quality_flag"] == "discovered_unverified"
    assert readiness["master_discovery"]["needs_master_review"] is True
    assert "needs_master_review:GFEX:ZZ" in readiness["warnings"]


def test_gfex_master_governance_persists_unknown_variety_discovery(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="GFEX",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="LC",
                contract="LC2601",
            ),
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="ZZ",
                contract="ZZ2601",
            ),
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        scope_id="gfex_all",
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )

    assert result["status"] == "warning"
    assert result["counts"]["contracts_written"] == 1
    assert result["counts"]["master_discovery_candidates"] == 1
    assert storage.list_master_discoveries(exchange="GFEX", variety_symbol="ZZ")


def test_gfex_master_governance_uses_promoted_discovery_instruments(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_master_discoveries([
        FuturesMasterDiscoveryCandidate(
            discovery_id="GFEX:PT",
            exchange="GFEX",
            variety_symbol="PT",
            candidate_instrument_id="CNF.PT.GFEX",
            candidate_series_id="CNF.PT.GFEX.main",
            candidate_name="GFEX Platinum",
            candidate_category="precious_metal",
            candidate_currency="CNY",
            candidate_unit="CNY/gram",
            first_seen_trade_date="2026-01-02",
            last_seen_trade_date="2026-01-02",
            observed_contracts=["PT2606"],
            confidence_score=0.95,
            quality_flag="discovered_verified",
            review_status="none",
        )
    ])
    promotion = storage.promote_master_discovery("GFEX:PT")
    assert promotion["status"] == "success"
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="GFEX",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    def fake_fetch_exchange_contract_bars_sync(self, exchange, trade_date):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="PT",
                contract="PT2606",
            )
        ]

    monkeypatch.setattr(
        OfficialFuturesMarketDataProvider,
        "fetch_exchange_contract_bars_sync",
        fake_fetch_exchange_contract_bars_sync,
    )

    result = FuturesMasterGovernanceService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["GFEX"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=False,
    )

    assert result["status"] == "success"
    assert result["counts"]["instruments"] == 4
    assert result["counts"]["contracts_written"] == 1
    assert storage.list_contracts(exchange="GFEX")[0]["instrument_id"] == "CNF.PT.GFEX"


def test_futures_storage_initializes_futures_db_and_upserts_bars(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])
    storage.upsert_source_manifests(registry["source_manifests"])

    series = registry["series"][0]
    bars = [
        FuturesBar(
            series_id=series.series_id,
            trade_date="2020-01-02",
            open=1.0,
            high=1.2,
            low=0.9,
            close=1.1,
            raw_payload_hash="h1",
            source="akshare",
            source_mode="direct",
            source_profile="akshare_futures",
        )
    ]

    first = storage.upsert_price_bars(bars)
    second = storage.upsert_price_bars(bars)
    changed = storage.upsert_price_bars([
        FuturesBar(
            series_id=series.series_id,
            trade_date="2020-01-02",
            open=1.0,
            high=1.2,
            low=0.9,
            close=1.15,
            raw_payload_hash="h2",
            source="akshare",
            source_mode="direct",
            source_profile="akshare_futures",
        )
    ])

    assert (tmp_path / "futures.db").exists()
    assert first["inserted"] == 1
    assert first["new_business_date_rows"] == 1
    assert first["new_business_dates"] == ["2020-01-02"]
    assert first["changelog_written"] == 1
    assert second["unchanged"] == 1
    assert second["changelog_written"] == 0
    assert changed["changed"] == 1
    assert changed["same_source_correction_rows"] == 1
    assert changed["same_source_correction_dates"] == ["2020-01-02"]
    assert changed["changelog_written"] == 1
    price_bar = storage.get_price_bars(series.series_id)[0]
    assert price_bar["close"] == 1.15
    assert "row_version" not in price_bar
    with storage.get_connection() as conn:
        rows = conn.execute(
            """
            SELECT dataset, change_type, series_id, observation_date, row_version
            FROM data_change_log ORDER BY sequence_id
            """
        ).fetchall()
    assert [dict(row) for row in rows] == [
        {
            "dataset": "futures_price_bars",
            "change_type": "insert",
            "series_id": series.series_id,
            "observation_date": "2020-01-02",
            "row_version": 1,
        },
        {
            "dataset": "futures_price_bars",
            "change_type": "update",
            "series_id": series.series_id,
            "observation_date": "2020-01-02",
            "row_version": 2,
        },
    ]
    manifests = storage.list_source_manifests(enabled_only=False)
    assert {item["source_profile"] for item in manifests} == {
        "exchange_official",
        "akshare_futures",
    }
    assert next(item for item in manifests if item["source_profile"] == "akshare_futures")[
        "coverage_target_years"
    ] == 10


def test_futures_storage_official_price_bar_supersedes_fallback(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])
    series = next(item for item in registry["series"] if item.series_id == "CNF.CU.SHFE.main")

    fallback_bar = FuturesBar(
        series_id=series.series_id,
        trade_date="2020-01-02",
        open=1.0,
        high=1.2,
        low=0.9,
        close=1.1,
        raw_payload_hash="fallback",
        source="akshare",
        source_mode="direct",
        source_profile="akshare_futures",
        source_interface="futures_zh_daily_sina",
    )
    official_bar = FuturesBar(
        series_id=series.series_id,
        trade_date="2020-01-02",
        open=1.0,
        high=1.3,
        low=0.8,
        close=1.2,
        raw_payload_hash="official",
        source="exchange_official",
        source_mode="direct",
        source_profile="exchange_official",
        source_interface="official_shfe_daily_kx_dat",
    )

    assert storage.upsert_price_bars([fallback_bar])["inserted"] == 1
    official_write = storage.upsert_price_bars([official_bar])
    assert official_write["inserted"] == 1
    assert official_write["source_upgrade_rows"] == 1
    assert official_write["source_upgrade_dates"] == ["2020-01-02"]
    assert official_write["new_business_date_rows"] == 0
    assert official_write["new_business_dates"] == []
    assert official_write["changelog_written"] == 2

    rows = storage.get_price_bars(series.series_id)
    assert len(rows) == 1
    assert rows[0]["source_profile"] == "exchange_official"
    assert rows[0]["close"] == 1.2
    with storage.get_connection() as conn:
        changes = conn.execute(
            """
            SELECT change_type, source_profile, old_hash, new_hash, row_version
            FROM data_change_log ORDER BY sequence_id
            """
        ).fetchall()
    assert [dict(row) for row in changes] == [
        {
            "change_type": "insert",
            "source_profile": "akshare_futures",
            "old_hash": None,
            "new_hash": "fallback",
            "row_version": 1,
        },
        {
            "change_type": "delete_marker",
            "source_profile": "akshare_futures",
            "old_hash": "fallback",
            "new_hash": None,
            "row_version": 2,
        },
        {
            "change_type": "insert",
            "source_profile": "exchange_official",
            "old_hash": None,
            "new_hash": "official",
            "row_version": 1,
        },
    ]


def test_futures_storage_advances_final_verification_without_semantic_change(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])
    series = next(item for item in registry["series"] if item.series_id == "CNF.CU.SHFE.main")
    provisional = FuturesBar(
        series_id=series.series_id,
        trade_date="2026-08-14",
        open=10,
        high=12,
        low=9,
        close=11,
        settlement=10.5,
        raw_payload_hash="same-final-values",
        source="exchange_official",
        source_mode="direct",
        source_profile="exchange_official",
        quality_flag="partial",
        metadata={
            "publication_state": "provisional",
            "publication_timezone": "Asia/Shanghai",
            "publication_cutoff": "18:00",
        },
    )
    finalized = replace(
        provisional,
        quality_flag="ok",
        metadata={
            **provisional.metadata,
            "publication_state": "final",
            "final_verified_at": "2026-08-14T21:30:00+08:00",
            "final_verified_run_id": 300,
        },
    )

    first = storage.upsert_price_bars([provisional], ingestion_run_id=299)
    second = storage.upsert_price_bars([finalized], ingestion_run_id=300)
    stored = storage.get_price_bars(series.series_id)[0]

    assert first["new_business_date_rows"] == 1
    assert second["unchanged"] == 1
    assert second["post_cutoff_verified_unchanged_rows"] == 1
    assert second["post_cutoff_verified_dates"] == ["2026-08-14"]
    assert second["changelog_written"] == 0
    assert stored["quality_flag"] == "ok"
    assert stored["metadata"]["publication_state"] == "final"
    assert stored["metadata"]["final_verified_run_id"] == 300


def test_futures_storage_preserves_contract_observed_metadata_on_market_data_upsert(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    contract_id = "CNF.CU.SHFE.CU2407"
    governed_contract = FuturesContract(
        contract_id=contract_id,
        instrument_id="CNF.CU.SHFE",
        exchange="SHFE",
        exchange_contract_code="CU2407",
        contract_month="2024-07",
        currency="CNY",
        unit="CNY/ton",
        source="exchange_official",
        metadata={
            "first_observed_trade_date": "2023-07-17",
            "last_observed_trade_date": "2024-07-15",
        },
    )
    market_data_contract = FuturesContract(
        contract_id=contract_id,
        instrument_id="CNF.CU.SHFE",
        exchange="SHFE",
        exchange_contract_code="CU2407",
        contract_month="2024-07",
        currency="CNY",
        unit="CNY/ton",
        source="exchange_official",
        metadata={"variety": "CU"},
    )

    storage.upsert_contracts([governed_contract])
    storage.upsert_contracts([market_data_contract])

    payload = storage.get_contract(contract_id)
    assert payload["metadata"]["first_observed_trade_date"] == "2023-07-17"
    assert payload["metadata"]["last_observed_trade_date"] == "2024-07-15"
    assert payload["metadata"]["variety"] == "CU"


def test_futures_storage_persists_contract_bars_mapping_and_calendar(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_categories(registry["categories"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])

    contract = FuturesContract(
        contract_id="CNF.CU.SHFE.CU2407",
        instrument_id="CNF.CU.SHFE",
        exchange="SHFE",
        exchange_contract_code="CU2407",
        contract_month="2024-07",
        currency="CNY",
        unit="CNY/ton",
        source="fixture",
    )
    contract_bar = FuturesContractBar(
        contract_id=contract.contract_id,
        instrument_id=contract.instrument_id,
        trade_date="2024-06-03",
        open=10,
        high=12,
        low=9,
        close=11,
        raw_payload_hash="contract-hash",
        source="exchange_official",
        source_mode="direct",
        source_profile="exchange_official",
        source_interface="fixture",
    )
    mapping = FuturesContinuousMapping(
        series_id="CNF.CU.SHFE.main",
        trade_date="2024-06-03",
        contract_id=contract.contract_id,
        exchange_contract_code="CU2407",
        instrument_id=contract.instrument_id,
        construction_method="official_open_interest_main",
        selection_open_interest=200,
        selection_volume=100,
    )

    storage.upsert_contracts([contract])
    write_result = storage.upsert_contract_price_bars([contract_bar])
    storage.upsert_continuous_mappings([mapping])
    calendar_result = FuturesCalendarService(storage, config.modules["commodity_market_data"]).seed_default_calendar(
        exchanges=["SHFE"],
        start_date="2024-06-01",
        end_date="2024-06-04",
    )

    assert write_result["inserted"] == 1
    assert write_result["changelog_written"] == 1
    assert storage.get_contract(contract.contract_id)["exchange_contract_code"] == "CU2407"
    assert storage.get_contract_price_bars(contract.contract_id)[0]["close"] == 11
    assert storage.list_continuous_mappings("CNF.CU.SHFE.main")[0]["contract_id"] == contract.contract_id
    with storage.get_connection() as conn:
        contract_change = conn.execute(
            """
            SELECT dataset, instrument_id, observation_date
            FROM data_change_log WHERE dataset = 'futures_contract_price_bars'
            """
        ).fetchone()
    assert dict(contract_change) == {
        "dataset": "futures_contract_price_bars",
        "instrument_id": contract.instrument_id,
        "observation_date": "2024-06-03",
    }
    assert calendar_result["calendar_rows"] == 4
    assert storage.get_latest_expected_trade_date("SHFE", as_of_date="2024-06-04")["trade_date"] == "2024-06-04"


def test_futures_calendar_seed_does_not_downgrade_verified_days(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="GFEX",
            trade_date="2026-06-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    result = FuturesCalendarService(
        storage,
        config.modules["commodity_market_data"],
    ).seed_default_calendar(
        exchanges=["GFEX"],
        start_date="2026-06-02",
        end_date="2026-06-03",
    )

    rows = storage.list_calendar_days(exchange="GFEX", start_date="2026-06-02", end_date="2026-06-03")
    row_by_date = {row["trade_date"]: row for row in rows}
    assert result["calendar_rows"] == 1
    assert row_by_date["2026-06-02"]["quality_flag"] == "backfilled_verified"
    assert row_by_date["2026-06-02"]["source_profile"] == "exchange_official_daily_probe"
    assert row_by_date["2026-06-03"]["quality_flag"] == "estimated"


def test_futures_storage_persists_trading_day_governance_tables(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])

    notice = FuturesCalendarNotice(
        notice_id="SHFE:notice:2024",
        exchange="SHFE",
        source_profile="exchange_official_calendar",
        notice_type="holiday_notice",
        title="2024 holiday notice",
        url="https://www.shfe.com.cn/notice",
        raw_content_hash="hash",
        raw_payload={"calendar": [{"trade_date": "2024-06-03", "is_trading_day": True}]},
        parse_status="parsed",
        confidence=0.9,
        derived_changes=[{"trade_date": "2024-06-03"}],
    )
    review = FuturesManualCalendarReview(
        review_id="review-1",
        status="review_required",
        decision="pending",
        reviewer="",
        reason="fixture ambiguous",
        evidence_ref=notice.notice_id,
        scope_type="exchange",
        exchange="SHFE",
        trade_dates=["2024-06-03"],
    )
    override = FuturesInstrumentCalendarOverride(
        override_id="override-1",
        instrument_id="CNF.CU.SHFE",
        exchange="SHFE",
        start_date="2024-06-03",
        end_date="2024-06-03",
        is_trading_day=True,
        manual_review_id=review.review_id,
    )

    assert storage.upsert_calendar_notices([notice]) == 1
    assert storage.upsert_manual_calendar_reviews([review]) == 1
    assert storage.upsert_instrument_calendar_overrides([override]) == 1

    assert storage.list_calendar_notices(exchange="SHFE")[0]["raw_payload"]["calendar"][0]["trade_date"] == "2024-06-03"
    assert storage.list_manual_calendar_reviews(status="review_required")[0]["evidence_ref"] == notice.notice_id
    assert storage.list_instrument_calendar_overrides(instrument_id="CNF.CU.SHFE")[0]["manual_review_id"] == review.review_id


def test_trading_day_governance_expands_dates_and_quality_gates(tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "enabled_exchanges": ["SHFE"],
        "quality_gates": {
            "dry_run_min_quality": "estimated",
            "production_min_quality": "official_parsed",
        },
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    service = FuturesTradingDayGovernanceService(storage, config.modules["commodity_market_data"])
    service.bootstrap_estimated_calendar(
        exchanges=["SHFE"],
        start_date="2024-06-01",
        end_date="2024-06-04",
    )

    dry_run = service.validate_quality_gate(
        service.expand_target_dates(
            exchanges=["SHFE"],
            start_date="2024-06-01",
            end_date="2024-06-04",
            dry_run=True,
        ),
        dry_run=True,
    )
    production = service.validate_quality_gate(
        service.expand_target_dates(
            exchanges=["SHFE"],
            start_date="2024-06-01",
            end_date="2024-06-04",
            dry_run=False,
        ),
        dry_run=False,
    )

    assert dry_run["target_dates_by_exchange"]["SHFE"] == ["2024-06-03", "2024-06-04"]
    assert dry_run["skipped_dates_by_exchange"]["SHFE"] == ["2024-06-01", "2024-06-02"]
    assert dry_run["production_write_eligible"] is True
    assert production["status"] == "blocked"
    assert "calendar_quality_below_threshold:SHFE:estimated<required:official_parsed" in production["blockers"]


def test_trading_day_governance_defaults_block_estimated_in_production(tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "enabled_exchanges": ["GFEX"],
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    service = FuturesTradingDayGovernanceService(storage, config.modules["commodity_market_data"])
    service.bootstrap_estimated_calendar(
        exchanges=["GFEX"],
        start_date="2026-06-22",
        end_date="2026-06-22",
    )

    result = service.validate_quality_gate(
        service.expand_target_dates(
            exchanges=["GFEX"],
            start_date="2026-06-22",
            end_date="2026-06-22",
            dry_run=False,
        ),
        dry_run=False,
    )

    assert result["target_dates_by_exchange"]["GFEX"] == ["2026-06-22"]
    assert result["minimum_quality"] == "backfilled_verified"
    assert result["status"] == "blocked"
    assert (
        "calendar_quality_below_threshold:GFEX:estimated<required:backfilled_verified"
        in result["blockers"]
    )


def test_normalize_provider_bars_marks_missing_extended_fields_partial():
    series = FuturesSeries(
        series_id="CNF.LC.GFEX.main",
        instrument_id="CNF.LC.GFEX",
        symbol="LC0",
        series_type="main_continuous",
        source_profile="akshare_futures",
        source="akshare",
        currency="CNY",
        unit="CNY/ton",
    )

    rows = normalize_provider_bars(
        [
            {
                "trade_date": "2023-08-11",
                "open": 210000,
                "high": 211700,
                "low": 205300,
                "close": 208800,
                "volume": 51821,
            }
        ],
        series,
        source="akshare",
        source_mode="direct",
        source_profile="akshare_futures",
        source_interface="futures_zh_daily_sina",
        parser_version="fixture",
    )

    assert rows[0].quality_flag == "partial"


def test_official_futures_calendar_provider_parses_structured_notice(tmp_path):
    provider = OfficialFuturesCalendarProvider(_research_config(tmp_path))
    notice = FuturesCalendarNotice(
        notice_id="SHFE:calendar:fixture",
        exchange="SHFE",
        source_profile="exchange_official_calendar",
        notice_type="calendar",
        raw_content_hash="hash",
        raw_payload={
            "calendar": [
                {"trade_date": "2024-06-03", "is_trading_day": True},
                {"trade_date": "2024-06-08", "is_trading_day": False},
            ]
        },
    )

    parsed = provider.parse_notice(notice)

    assert parsed.review_required is False
    assert parsed.notice.parse_status == "parsed"
    assert [item.trade_date for item in parsed.calendar_days] == ["2024-06-03", "2024-06-08"]
    assert parsed.calendar_days[0].quality_flag == "official_parsed"


def test_official_futures_provider_probe_classifies_rows_and_keeps_empty_unresolved(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"]}
    }
    provider = OfficialFuturesMarketDataProvider(config)

    monkeypatch.setattr(
        provider,
        "_request_exchange_payload",
        lambda session, exchange, trade_date: {
            "o_curinstrument": [
                {
                    "PRODUCTGROUPID": "cu",
                    "DELIVERYMONTH": "2407",
                    "OPENPRICE": "10",
                    "HIGHESTPRICE": "12",
                    "LOWESTPRICE": "9",
                    "CLOSEPRICE": "11",
                }
            ]
        },
    )

    trading = provider.probe_exchange_trading_day("SHFE", "2024-06-03")
    assert trading.status == "trading"
    assert trading.is_trading_day is True
    assert trading.row_count == 1

    monkeypatch.setattr(provider, "_request_exchange_payload", lambda session, exchange, trade_date: {"o_curinstrument": []})
    empty = provider.probe_exchange_trading_day("SHFE", "2024-06-08")
    assert empty.status == "unresolved"
    assert empty.is_trading_day is None
    assert empty.row_count == 0
    assert empty.metadata["classification_rule"] == "official_empty_payload_unresolved"


def test_official_futures_provider_probe_never_closes_empty_payload(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"]}
    }
    provider = OfficialFuturesMarketDataProvider(config)

    monkeypatch.setattr(provider, "_request_exchange_payload", lambda session, exchange, trade_date: {"o_curinstrument": []})

    result = provider.probe_exchange_trading_day("SHFE", "2000-01-04")

    assert result.status == "unresolved"
    assert result.is_trading_day is None
    assert result.failure_reason == "official daily endpoint returned no contract rows"
    assert result.metadata["classification_rule"] == "official_empty_payload_unresolved"


def test_official_futures_provider_probe_never_closes_no_report_response(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"]}
    }
    provider = OfficialFuturesMarketDataProvider(config)

    def _raise(*args, **kwargs):
        raise OfficialFuturesSourceUnavailable("404 Client Error: Not Found")

    monkeypatch.setattr(provider, "_request_exchange_payload", _raise)

    result = provider.probe_exchange_trading_day("SHFE", "2000-01-04")

    assert result.status == "unresolved"
    assert result.is_trading_day is None
    assert result.metadata["classification_rule"] == "official_no_report_unresolved"


def test_official_futures_provider_probe_keeps_failures_unresolved(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"]}
    }
    provider = OfficialFuturesMarketDataProvider(config)

    def _raise(*args, **kwargs):
        raise OfficialFuturesSourceUnavailable("timeout")

    monkeypatch.setattr(provider, "_request_exchange_payload", _raise)

    result = provider.probe_exchange_trading_day("SHFE", "2024-06-03")

    assert result.status == "unresolved"
    assert result.is_trading_day is None
    assert "timeout" in result.failure_reason


def test_official_calendar_backfill_writes_verified_rows_and_no_weekday_guess(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "enabled_exchanges": ["SHFE"],
        "official_calendar_backfill": {
            "start_date": "2010-01-01",
            "retry_unresolved_pause_seconds": 0,
        },
    }
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"]}
    }
    storage = FuturesStorageManager(config)
    storage.initialize()

    def _probe(self, exchange, trade_date):
        if trade_date == "2024-06-03":
            return OfficialFuturesDailyProbeResult(
                exchange=exchange,
                trade_date=trade_date,
                status="trading",
                is_trading_day=True,
                row_count=2,
                source_interface="fixture",
                evidence_url="https://official.example/20240603",
                parser_version="fixture.v1",
                payload_hash="hash-trading",
            )
        if trade_date == "2024-06-04":
            return OfficialFuturesDailyProbeResult(
                exchange=exchange,
                trade_date=trade_date,
                status="closed",
                is_trading_day=False,
                row_count=0,
                source_interface="fixture",
                evidence_url="https://official.example/20240604",
                parser_version="fixture.v1",
                payload_hash="hash-closed",
                metadata={"classification_rule": "official_closure_notice"},
            )
        return OfficialFuturesDailyProbeResult(
            exchange=exchange,
            trade_date=trade_date,
            status="unresolved",
            is_trading_day=None,
            row_count=0,
            source_interface="fixture",
            evidence_url="https://official.example/20240605",
            parser_version="fixture.v1",
            failure_reason="fixture failure",
        )

    monkeypatch.setattr("research.providers.official_futures.OfficialFuturesMarketDataProvider.probe_exchange_trading_day", _probe)

    result = FuturesOfficialCalendarBackfillService(storage, config, config.modules["commodity_market_data"]).run(
        exchanges=["SHFE"],
        start_date="2024-06-03",
        end_date="2024-06-05",
    )
    rows = storage.list_calendar_days(exchange="SHFE", start_date="2024-06-03", end_date="2024-06-05")

    assert result["status"] == "blocked"
    assert result["totals"]["rows_written"] == 2
    assert result["totals"]["unresolved_dates"] == 1
    assert [row["trade_date"] for row in rows] == ["2024-06-03", "2024-06-04"]
    assert {row["quality_flag"] for row in rows} == {"backfilled_verified"}
    assert storage.list_manual_calendar_reviews(status="review_required")[0]["metadata"]["unresolved_count"] == 1


def test_official_calendar_backfill_reports_dce_browser_route_metrics(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "enabled_exchanges": ["DCE"],
        "official_calendar_backfill": {
            "retry_unresolved_passes": 0,
            "retry_unresolved_pause_seconds": 0,
        },
    }
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]}
    }
    storage = FuturesStorageManager(config)
    storage.initialize()

    def _probe(self, exchange, trade_date):
        self._increment_metric("DCE", "challenge_count", 1)
        self._increment_metric("DCE", "dce_proxy_lease_count", 2)
        self._increment_metric("DCE", "dce_proxy_rotation_count", 1)
        self._increment_metric("DCE", "dce_proxy_success_count", 1)
        self._increment_metric("DCE", "dce_proxy_expired_count", 1)
        self._increment_metric("DCE", "dce_route_rate_limit_count", 1)
        self._increment_metric("DCE", "dce_payload_request_count", 1)
        self._increment_metric("DCE", "dce_payload_cache_hit_count", 1)
        return OfficialFuturesDailyProbeResult(
            exchange=exchange,
            trade_date=trade_date,
            status="trading",
            is_trading_day=True,
            row_count=2,
            source_interface="fixture",
            evidence_url="https://official.example/20240603",
            parser_version="fixture.v1",
            payload_hash="hash-trading",
        )

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.probe_exchange_trading_day",
        _probe,
    )

    result = FuturesOfficialCalendarBackfillService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2024-06-03",
        end_date="2024-06-03",
    )

    assert result["status"] == "success"
    assert result["totals"]["challenge_count"] == 1
    assert result["totals"]["dce_proxy_lease_count"] == 2
    assert result["totals"]["dce_proxy_rotation_count"] == 1
    assert result["totals"]["dce_proxy_success_count"] == 1
    assert result["totals"]["dce_proxy_expired_count"] == 1
    assert result["totals"]["dce_route_rate_limit_count"] == 1
    assert result["totals"]["dce_payload_request_count"] == 1
    assert result["totals"]["dce_payload_cache_hit_count"] == 1
    assert result["exchanges"][0]["dce_proxy_lease_count"] == 2


def test_official_calendar_backfill_preserves_strong_existing_evidence(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "enabled_exchanges": ["DCE"],
        "official_calendar_backfill": {
            "retry_unresolved_passes": 0,
            "retry_unresolved_pause_seconds": 0,
        },
    }
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]}
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar(
        [
            FuturesTradingCalendarDay(
                exchange="DCE",
                trade_date="2024-06-03",
                is_trading_day=True,
                source_profile="exchange_official_daily_probe",
                quality_flag="backfilled_verified",
                evidence_url="https://official.example/20240603",
                metadata={
                    "classification_status": "trading",
                    "classification_rule": "official_daily_rows",
                    "row_count": 232,
                },
            )
        ]
    )

    def _probe(self, exchange, trade_date):
        return OfficialFuturesDailyProbeResult(
            exchange=exchange,
            trade_date=trade_date,
            status="unresolved",
            is_trading_day=None,
            row_count=0,
            source_interface="fixture",
            evidence_url=f"https://official.example/{trade_date}",
            parser_version="fixture.v1",
            failure_reason=(
                "official DCE routes exhausted; "
                "last_error=browser operation timed out"
            ),
            metadata={
                "failure_category": "dce_anti_bot_challenge",
                "is_retryable": False,
            },
        )

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.probe_exchange_trading_day",
        _probe,
    )

    result = FuturesOfficialCalendarBackfillService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2024-06-03",
        end_date="2024-06-04",
    )

    exchange_result = result["exchanges"][0]
    assert result["status"] == "blocked"
    assert result["totals"]["preserved_verified"] == 1
    assert result["totals"]["unresolved_dates"] == 1
    assert exchange_result["preserved_verified_dates"] == ["2024-06-03"]
    assert exchange_result["failure_samples"][0]["trade_date"] == "2024-06-04"
    rows = storage.list_calendar_days(
        exchange="DCE",
        start_date="2024-06-03",
        end_date="2024-06-04",
    )
    assert len(rows) == 1
    assert rows[0]["metadata"]["classification_rule"] == "official_daily_rows"


def test_official_calendar_backfill_retries_unresolved_dates_at_task_end(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "enabled_exchanges": ["GFEX"],
        "official_calendar_backfill": {
            "start_date": "2022-12-22",
            "retry_unresolved_passes": 1,
            "retry_unresolved_pause_seconds": 0,
        },
    }
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["GFEX"]}
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    attempts = {}

    def _probe(self, exchange, trade_date):
        attempts[trade_date] = attempts.get(trade_date, 0) + 1
        if trade_date == "2024-06-04" and attempts[trade_date] == 1:
            return OfficialFuturesDailyProbeResult(
                exchange=exchange,
                trade_date=trade_date,
                status="unresolved",
                is_trading_day=None,
                row_count=0,
                source_interface="fixture",
                evidence_url="https://official.example/20240604",
                parser_version="fixture.v1",
                failure_reason="gfex_html_challenge http_status=567",
                metadata={"failure_category": "possible_anti_bot_or_ip_risk_control", "is_retryable": True},
            )
        return OfficialFuturesDailyProbeResult(
            exchange=exchange,
            trade_date=trade_date,
            status="trading",
            is_trading_day=True,
            row_count=2,
            source_interface="fixture",
            evidence_url=f"https://official.example/{trade_date.replace('-', '')}",
            parser_version="fixture.v1",
            payload_hash=f"hash-{trade_date}",
        )

    monkeypatch.setattr("research.providers.official_futures.OfficialFuturesMarketDataProvider.probe_exchange_trading_day", _probe)

    result = FuturesOfficialCalendarBackfillService(storage, config, config.modules["commodity_market_data"]).run(
        exchanges=["GFEX"],
        start_date="2024-06-03",
        end_date="2024-06-05",
    )
    rows = storage.list_calendar_days(exchange="GFEX", start_date="2024-06-03", end_date="2024-06-05")

    assert result["status"] == "success"
    assert result["totals"]["rows_written"] == 3
    assert result["totals"]["unresolved_dates"] == 0
    assert result["exchanges"][0]["retry_passes_attempted"] == 1
    assert result["exchanges"][0]["retry_dates_resolved"] == 1
    assert attempts["2024-06-04"] == 2
    assert [row["trade_date"] for row in rows] == ["2024-06-03", "2024-06-04", "2024-06-05"]
    assert storage.list_manual_calendar_reviews(status="review_required") == []


def test_official_calendar_backfill_does_not_retry_non_retryable_dce_challenge(
    monkeypatch,
    tmp_path,
):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "enabled_exchanges": ["DCE"],
        "official_calendar_backfill": {
            "start_date": "2026-06-17",
            "retry_unresolved_passes": 1,
            "retry_unresolved_pause_seconds": 60,
        },
    }
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]}
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    attempts = {"count": 0}

    def _probe(self, exchange, trade_date):
        attempts["count"] += 1
        return OfficialFuturesDailyProbeResult(
            exchange=exchange,
            trade_date=trade_date,
            status="unresolved",
            is_trading_day=None,
            row_count=0,
            source_interface="official_dce_day_quotes",
            evidence_url="http://www.dce.com.cn/dcereport/publicweb/dailystat/dayQuotes",
            parser_version="fixture.v1",
            failure_reason="official DCE dayQuotes anti-bot challenge: HTTP 412",
            metadata={
                "failure_category": "dce_anti_bot_challenge",
                "is_retryable": False,
                "suspected_local_ip_risk_control": True,
            },
        )

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.probe_exchange_trading_day",
        _probe,
    )

    result = FuturesOfficialCalendarBackfillService(
        storage,
        config,
        config.modules["commodity_market_data"],
    ).run(
        exchanges=["DCE"],
        start_date="2026-06-17",
        end_date="2026-06-17",
    )

    assert result["status"] == "blocked"
    assert result["exchanges"][0]["retry_passes_attempted"] == 0
    assert attempts["count"] == 1


def test_official_calendar_backfill_max_days_reports_partial_not_unresolved(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "enabled_exchanges": ["DCE"],
        "official_calendar_backfill": {
            "start_date": "2000-06-01",
            "retry_unresolved_passes": 1,
            "retry_unresolved_pause_seconds": 0,
        },
    }
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]}
    }
    storage = FuturesStorageManager(config)
    storage.initialize()

    def _probe(self, exchange, trade_date):
        return OfficialFuturesDailyProbeResult(
            exchange=exchange,
            trade_date=trade_date,
            status="trading",
            is_trading_day=True,
            row_count=2,
            source_interface="fixture",
            evidence_url=f"https://official.example/{trade_date.replace('-', '')}",
            parser_version="fixture.v1",
            payload_hash=f"hash-{trade_date}",
        )

    monkeypatch.setattr("research.providers.official_futures.OfficialFuturesMarketDataProvider.probe_exchange_trading_day", _probe)

    result = FuturesOfficialCalendarBackfillService(storage, config, config.modules["commodity_market_data"]).run(
        exchanges=["DCE"],
        start_date="2000-06-01",
        end_date="2000-06-05",
        dry_run=True,
        max_days=2,
    )

    assert result["status"] == "partial"
    assert result["totals"]["request_count"] == 2
    assert result["totals"]["unresolved_dates"] == 0
    assert result["totals"]["truncated_dates"] == 1
    assert result["exchanges"][0]["status"] == "partial"
    assert result["exchanges"][0]["truncated_from_date"] == "2000-06-05"
    assert result["exchanges"][0]["failure_samples"] == []
    assert storage.list_manual_calendar_reviews(status="review_required") == []


def test_futures_publication_policy_rejects_invalid_repair_window(tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "publication_policy": {"repair_lookback_days": 2}
    }
    storage = FuturesStorageManager(config)
    storage.initialize()

    with pytest.raises(ValueError, match="repair_lookback_days must be from 3 through 5"):
        FuturesTradingDayGovernanceService(
            storage,
            config.modules["commodity_market_data"],
        )


def test_futures_sync_stamps_pre_cutoff_and_post_cutoff_publication_state(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    service = FuturesMarketDataSyncService(storage, config)
    complete_bar = FuturesBar(
        series_id="CNF.CU.SHFE.main",
        trade_date="2026-08-14",
        open=10,
        high=12,
        low=9,
        close=11,
        settlement=10.5,
        quality_flag="ok",
        raw_payload_hash="publication-state",
    )

    provisional = service._with_publication_state(
        complete_bar,
        exchange="SHFE",
        run_at=datetime(2026, 8, 14, 10, 0, tzinfo=ZoneInfo("Asia/Shanghai")),
        ingestion_run_id=289,
    )
    finalized = service._with_publication_state(
        complete_bar,
        exchange="SHFE",
        run_at=datetime(2026, 8, 14, 21, 30, tzinfo=ZoneInfo("Asia/Shanghai")),
        ingestion_run_id=293,
    )
    incomplete = service._with_publication_state(
        replace(complete_bar, close=None, settlement=None, quality_flag="partial"),
        exchange="SHFE",
        run_at=datetime(2026, 8, 14, 21, 30, tzinfo=ZoneInfo("Asia/Shanghai")),
        ingestion_run_id=293,
    )

    assert provisional.metadata["publication_state"] == "provisional"
    assert provisional.metadata["finalization_reason"] == "before_publication_cutoff"
    assert provisional.metadata["publication_cutoff_at"] == "2026-08-14T18:00:00+08:00"
    assert finalized.metadata["publication_state"] == "final"
    assert finalized.metadata["final_verified_run_id"] == 293
    assert incomplete.metadata["publication_state"] == "provisional"
    assert incomplete.metadata["finalization_reason"] == "incomplete_final_fields"


def test_futures_sync_finalizes_official_untraded_settlement_after_cutoff(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    service = FuturesMarketDataSyncService(storage, config)
    untraded = FuturesBar(
        series_id="CNF.WR.SHFE.main",
        trade_date="2026-09-14",
        open=None,
        high=None,
        low=None,
        close=3394.0,
        settlement=3394.0,
        volume=0.0,
        open_interest=38.0,
        quality_flag="official_untraded_with_settlement",
        raw_payload_hash="untraded-settlement",
    )

    before_cutoff = service._with_publication_state(
        untraded,
        exchange="SHFE",
        run_at=datetime(2026, 9, 14, 10, 0, tzinfo=ZoneInfo("Asia/Shanghai")),
        ingestion_run_id=428,
    )
    after_cutoff = service._with_publication_state(
        untraded,
        exchange="SHFE",
        run_at=datetime(2026, 9, 14, 21, 30, tzinfo=ZoneInfo("Asia/Shanghai")),
        ingestion_run_id=429,
    )
    empty_volume = service._with_publication_state(
        replace(untraded, volume=None, quality_flag="partial"),
        exchange="SHFE",
        run_at=datetime(2026, 9, 14, 21, 30, tzinfo=ZoneInfo("Asia/Shanghai")),
        ingestion_run_id=429,
    )

    assert before_cutoff.metadata["publication_state"] == "provisional"
    assert before_cutoff.metadata["finalization_reason"] == "before_publication_cutoff"
    assert after_cutoff.metadata["publication_state"] == "final"
    assert after_cutoff.metadata["finalization_reason"] == "publication_eligible_complete_payload"
    assert empty_volume.metadata["publication_state"] == "provisional"
    assert empty_volume.metadata["finalization_reason"] == "incomplete_final_fields"


def test_official_calendar_daily_window_repairs_weak_dce_row(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "enabled_exchanges": ["DCE"],
        "publication_policy": {
            "repair_lookback_days": 5,
            "exchanges": {"DCE": {"timezone": "Asia/Shanghai", "cutoff": "18:00"}},
        },
        "official_calendar_backfill": {
            "retry_unresolved_passes": 0,
            "retry_unresolved_pause_seconds": 0,
        },
    }
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]}
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar(
        [
            FuturesTradingCalendarDay(
                exchange="DCE",
                trade_date="2026-08-12",
                is_trading_day=False,
                source_profile="exchange_official_daily_probe",
                quality_flag="backfilled_verified",
                metadata={"classification_rule": "official_empty_payload"},
            )
        ]
    )

    def _probe(self, exchange, trade_date):
        return OfficialFuturesDailyProbeResult(
            exchange=exchange,
            trade_date=trade_date,
            status="trading",
            is_trading_day=True,
            row_count=2,
            source_interface="fixture",
            evidence_url=f"https://official.example/{trade_date}",
            parser_version="fixture.v1",
            payload_hash=f"hash-{trade_date}",
            metadata={"classification_rule": "official_daily_rows"},
        )

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.probe_exchange_trading_day",
        _probe,
    )
    result = FuturesOfficialCalendarBackfillService(
        storage,
        config,
        config.modules["commodity_market_data"],
        now_provider=lambda: datetime(2026, 8, 14, 12, 0, tzinfo=ZoneInfo("Asia/Shanghai")),
    ).run(exchanges=["DCE"])

    repaired = storage.list_calendar_days(
        exchange="DCE",
        start_date="2026-08-09",
        end_date="2026-08-13",
    )
    repaired_by_date = {item["trade_date"]: item for item in repaired}
    assert result["status"] == "success"
    assert result["start_date"] == "2026-08-09"
    assert result["end_date"] == "2026-08-13"
    assert result["exchanges"][0]["publication_as_of_date"] == "2026-08-13"
    assert result["exchanges"][0]["repaired_dates"] == ["2026-08-12"]
    assert repaired_by_date["2026-08-09"]["metadata"]["classification_rule"] == "deterministic_weekend"
    assert repaired_by_date["2026-08-12"]["is_trading_day"] is True
    assert repaired_by_date["2026-08-12"]["metadata"]["calendar_repair"] is True


@pytest.mark.parametrize(
    ("hour", "expected_status", "expected_reason_prefix"),
    [
        (12, "warning", "not_yet_due_before_publication_cutoff"),
        (19, "blocked", "post_cutoff_empty_or_no_report"),
    ],
)
def test_official_calendar_empty_current_date_respects_cutoff(
    monkeypatch,
    tmp_path,
    hour,
    expected_status,
    expected_reason_prefix,
):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["trading_day_governance"] = {
        "enabled_exchanges": ["DCE"],
        "publication_policy": {
            "repair_lookback_days": 5,
            "exchanges": {"DCE": {"timezone": "Asia/Shanghai", "cutoff": "18:00"}},
        },
        "official_calendar_backfill": {"retry_unresolved_passes": 0},
    }
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["DCE"]}
    }
    storage = FuturesStorageManager(config)
    storage.initialize()

    def _probe(self, exchange, trade_date):
        return OfficialFuturesDailyProbeResult(
            exchange=exchange,
            trade_date=trade_date,
            status="unresolved",
            is_trading_day=None,
            row_count=0,
            source_interface="fixture",
            evidence_url="https://official.example/empty",
            parser_version="fixture.v1",
            failure_reason="official daily endpoint returned no contract rows",
            metadata={"classification_rule": "official_empty_payload_unresolved"},
        )

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.probe_exchange_trading_day",
        _probe,
    )
    result = FuturesOfficialCalendarBackfillService(
        storage,
        config,
        config.modules["commodity_market_data"],
        now_provider=lambda: datetime(2026, 8, 14, hour, 0, tzinfo=ZoneInfo("Asia/Shanghai")),
    ).run(
        exchanges=["DCE"],
        start_date="2026-08-14",
        end_date="2026-08-14",
    )

    assert result["status"] == expected_status
    assert result["exchanges"][0]["failure_samples"][0]["reason"].startswith(
        expected_reason_prefix
    )
    if hour < 18:
        assert result["totals"]["not_yet_due_dates"] == 1
        assert result["blockers"] == []
    else:
        assert result["totals"]["blocking_unresolved_dates"] == 1
        assert result["blockers"] == ["unresolved_official_calendar_dates"]


def test_governance_daily_window_reports_expected_and_internal_gaps(tmp_path):
    config = _research_config(tmp_path)
    module_cfg = config.modules["commodity_market_data"]
    module_cfg["trading_day_governance"] = {
        "enabled_exchanges": ["DCE"],
        "publication_policy": {
            "repair_lookback_days": 5,
            "exchanges": {"DCE": {"timezone": "Asia/Shanghai", "cutoff": "18:00"}},
        },
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(module_cfg)
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])
    storage.upsert_trading_calendar(
        [
            FuturesTradingCalendarDay(
                exchange="DCE",
                trade_date=(date(2026, 8, 9) + timedelta(days=index)).isoformat(),
                is_trading_day=True,
                source_profile="exchange_official_daily_probe",
                quality_flag="backfilled_verified",
                metadata={"classification_rule": "fixture"},
            )
            for index in range(1, 5)
        ]
    )
    storage.upsert_price_bars(
        [
            FuturesBar(
                series_id="CNF.I.DCE.main",
                trade_date=trade_date,
                open=10,
                high=12,
                low=9,
                close=11,
                raw_payload_hash=f"coverage-{trade_date}",
            )
            for trade_date in ("2026-08-10", "2026-08-13")
        ]
    )

    result = FuturesTradingDayGovernanceService(
        storage,
        module_cfg,
        now_provider=lambda: datetime(2026, 8, 14, 12, 0, tzinfo=ZoneInfo("Asia/Shanghai")),
    ).expand_target_dates(exchanges=["DCE"])
    diagnostic = result["exchange_diagnostics"]["DCE"]

    assert result["start_date"] == "2026-08-09"
    assert result["end_date"] == "2026-08-13"
    assert result["target_dates_by_exchange"]["DCE"] == [
        "2026-08-10",
        "2026-08-11",
        "2026-08-12",
        "2026-08-13",
    ]
    assert result["skipped_dates_by_exchange"]["DCE"] == ["2026-08-09"]
    assert result["blockers"] == []
    assert diagnostic["publication_as_of_date"] == "2026-08-13"
    assert diagnostic["expected_latest_trading_date"] == "2026-08-13"
    assert diagnostic["actual_latest_price_date"] == "2026-08-13"
    assert diagnostic["recent_uncovered_dates"] == ["2026-08-11", "2026-08-12"]


def test_exchange_completeness_counts_existing_rows_and_lifecycle_skips(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])
    series = next(item for item in registry["series"] if item.series_id == "CNF.I.DCE.main")
    storage.upsert_price_bars(
        [
            FuturesBar(
                series_id=series.series_id,
                trade_date="2026-08-13",
                open=10,
                high=12,
                low=9,
                close=11,
                raw_payload_hash="existing-unchanged",
            )
        ]
    )
    calendar_gate = {
        "target_dates_by_exchange": {"DCE": ["2026-08-12", "2026-08-13"]},
        "exchange_diagnostics": {
            "DCE": {
                "requested_start_date": "2026-08-12",
                "requested_end_date": "2026-08-13",
                "publication_cutoff": "18:00",
                "publication_timezone": "Asia/Shanghai",
                "publication_as_of_date": "2026-08-13",
                "expected_latest_trading_date": "2026-08-13",
                "repaired_dates": ["2026-08-12"],
                "blockers": [],
                "warnings": [],
            }
        },
    }
    service = FuturesMarketDataSyncService(storage, config)
    partial = service._build_exchange_completeness(
        target_series=[series],
        series_results=[
            {
                "series_id": series.series_id,
                "status": "partial",
                "target_trade_dates": ["2026-08-12", "2026-08-13"],
            }
        ],
        calendar_gate=calendar_gate,
        dry_run=False,
    )["DCE"]
    skipped = service._build_exchange_completeness(
        target_series=[series],
        series_results=[{"series_id": series.series_id, "status": "lifecycle_skip"}],
        calendar_gate=calendar_gate,
        dry_run=False,
    )["DCE"]

    assert partial["status"] == "partial"
    assert partial["actual_latest_price_date"] == "2026-08-13"
    assert partial["remaining_missing_dates"] == ["2026-08-12"]
    assert skipped["status"] == "success"
    assert skipped["required_target_dates"] == []
    assert skipped["lifecycle_skipped_series"] == 1


def test_exchange_completeness_requires_finalized_eligible_date_but_ignores_future_provisional(
    tmp_path,
):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])
    series = next(item for item in registry["series"] if item.series_id == "CNF.CU.SHFE.main")
    final_13 = FuturesBar(
        series_id=series.series_id,
        trade_date="2026-08-13",
        open=10,
        high=12,
        low=9,
        close=11,
        settlement=10.5,
        raw_payload_hash="final-13",
        source="exchange_official",
        source_mode="direct",
        source_profile="exchange_official",
        quality_flag="ok",
        metadata={"publication_state": "final"},
    )
    provisional_14 = replace(
        final_13,
        trade_date="2026-08-14",
        close=None,
        settlement=None,
        quality_flag="partial",
        raw_payload_hash="provisional-14",
        metadata={
            "publication_state": "provisional",
            "publication_timezone": "Asia/Shanghai",
            "publication_cutoff": "18:00",
        },
    )
    storage.upsert_price_bars([final_13, provisional_14])
    service = FuturesMarketDataSyncService(storage, config)

    def calendar_gate(target_date):
        return {
            "target_dates_by_exchange": {"SHFE": [target_date]},
            "exchange_diagnostics": {
                "SHFE": {
                    "requested_start_date": target_date,
                    "requested_end_date": target_date,
                    "publication_cutoff": "18:00",
                    "publication_timezone": "Asia/Shanghai",
                    "publication_as_of_date": target_date,
                    "expected_latest_trading_date": target_date,
                    "blockers": [],
                    "warnings": [],
                }
            },
        }

    before_cutoff = service._build_exchange_completeness(
        target_series=[series],
        series_results=[
            {
                "series_id": series.series_id,
                "status": "success",
                "target_trade_dates": ["2026-08-13"],
            }
        ],
        calendar_gate=calendar_gate("2026-08-13"),
        dry_run=False,
    )["SHFE"]
    after_cutoff = service._build_exchange_completeness(
        target_series=[series],
        series_results=[
            {
                "series_id": series.series_id,
                "status": "success",
                "target_trade_dates": ["2026-08-14"],
            }
        ],
        calendar_gate=calendar_gate("2026-08-14"),
        dry_run=False,
    )["SHFE"]

    assert before_cutoff["status"] == "success"
    assert before_cutoff["finalized_latest_price_date"] == "2026-08-13"
    assert before_cutoff["remaining_provisional_dates"] == []
    assert after_cutoff["status"] == "partial"
    assert after_cutoff["actual_latest_price_date"] == "2026-08-14"
    assert after_cutoff["finalized_latest_price_date"] == "2026-08-13"
    assert after_cutoff["remaining_provisional_dates"] == ["2026-08-14"]
    assert after_cutoff["blockers"] == [
        "stale_provisional_price_coverage:SHFE:2026-08-14"
    ]


def test_default_futures_registry_includes_domestic_p0_universe(tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["registry"] = {"include_default_p0_universe": True}

    registry = default_futures_registry(config.modules["commodity_market_data"])
    instrument_ids = {item.instrument_id for item in registry["instruments"]}
    series_ids = {item.series_id for item in registry["series"]}
    categories = {item.category for item in registry["categories"]}

    assert len(instrument_ids) >= 40
    assert {"ferrous", "nonferrous", "precious_metal", "energy", "chemical", "agriculture"}.issubset(
        categories
    )
    assert {
        "CNF.ZC.CZCE",
        "CNF.RB.SHFE",
        "CNF.CU.SHFE",
        "CNF.SC.INE",
        "CNF.TA.CZCE",
        "CNF.LC.GFEX",
        "CNF.FG.CZCE",
    }.issubset(instrument_ids)
    assert "CNF.CU.SHFE.main" in series_ids


def test_futures_id_helpers_are_deterministic():
    assert make_futures_instrument_id("cu", "shfe") == "CNF.CU.SHFE"
    assert make_futures_instrument_id("cl", "cme", namespace="glf") == "GLF.CL.CME"
    assert make_futures_contract_id("CNF.CU.SHFE", "cu2407") == "CNF.CU.SHFE.CU2407"
    assert make_futures_series_id("CNF.CU.SHFE") == "CNF.CU.SHFE.main"
    assert make_futures_series_id("CNF.CU.SHFE", "index_continuous") == "CNF.CU.SHFE.index"
    assert infer_contract_month("CU2407") == "2024-07"
    assert infer_contract_month("TA409") == "2024-09"
    assert infer_contract_month("TC511", exchange="CZCE", trade_date="2015-10-15") == "2015-11"
    assert infer_contract_month("TA409", exchange="CZCE", trade_date="2024-06-03") == "2024-09"


def test_czce_three_digit_contract_month_uses_trade_date_context():
    cases = [
        ("SA306", "2022-06-16", "2023-06"),
        ("SH406", "2023-09-15", "2024-06"),
        ("FG612", "2015-12-15", "2016-12"),
        ("MA110", "2020-10-23", "2021-10"),
        ("CF609", "2015-10-15", "2016-09"),
        ("ZC901", "2018-01-09", "2019-01"),
        ("SH610", "2025-10-23", "2026-10"),
        ("SF908", "2018-08-15", "2019-08"),
        ("UR006", "2019-08-09", "2020-06"),
        ("PF611", "2025-11-17", "2026-11"),
        ("FG411", "2023-11-15", "2024-11"),
        ("PL601", "2025-07-22", "2026-01"),
        ("TA107", "2020-07-15", "2021-07"),
        ("CY907", "2018-07-16", "2019-07"),
        ("ZC211", "2021-11-08", "2022-11"),
        ("PM009", "2019-09-17", "2020-09"),
        ("SM308", "2022-08-15", "2023-08"),
        ("PF403", "2023-03-15", "2024-03"),
        ("CF707", "2016-07-15", "2017-07"),
        ("FG312", "2022-12-15", "2023-12"),
        ("TC602", "2015-10-15", "2016-02"),
        ("SF606", "2015-10-15", "2016-06"),
        ("PR506", "2024-08-30", "2025-06"),
        ("RS509", "2024-09-18", "2025-09"),
        ("FG602", "2015-10-15", "2016-02"),
        ("CF703", "2016-03-15", "2017-03"),
        ("OI405", "2023-05-18", "2024-05"),
        ("SR709", "2016-03-15", "2017-09"),
        ("ZC808", "2017-08-08", "2018-08"),
        ("MA903", "2018-03-15", "2019-03"),
        ("LR801", "2017-01-17", "2018-01"),
        ("SA210", "2021-10-22", "2022-10"),
        ("PF508", "2024-08-15", "2025-08"),
        ("CF903", "2018-03-15", "2019-03"),
        ("RM207", "2021-07-15", "2022-07"),
        ("RI307", "2022-07-15", "2023-07"),
        ("WH607", "2015-10-15", "2016-07"),
        ("CF103", "2020-03-16", "2021-03"),
        ("TA006", "2019-06-18", "2020-06"),
        ("TA310", "2022-10-24", "2023-10"),
        ("RI911", "2018-11-15", "2019-11"),
        ("AP204", "2021-04-16", "2022-04"),
        ("CF807", "2017-07-17", "2018-07"),
        ("PF410", "2023-10-23", "2024-10"),
        ("RM403", "2023-03-15", "2024-03"),
        ("OI305", "2022-05-19", "2023-05"),
        ("UR001", "2019-08-09", "2020-01"),
        ("RM203", "2021-03-15", "2022-03"),
        ("SA607", "2025-07-15", "2026-07"),
        ("UR101", "2020-01-16", "2021-01"),
    ]

    for code, trade_date, expected_month in cases:
        assert infer_contract_month(code, exchange="CZCE", trade_date=trade_date) == expected_month


def test_price_artifacts_keep_czce_three_digit_month_on_historical_trade_date(tmp_path):
    provider = OfficialFuturesMarketDataProvider(_research_config(tmp_path))
    series = FuturesSeries(
        series_id="CNF.TC.CZCE.main",
        instrument_id="CNF.TC.CZCE",
        symbol="TC0",
        series_type="main_continuous",
        source_profile="exchange_official",
        source="exchange_official",
        unit="CNY/ton",
    )
    row = OfficialFuturesContractBar(
        exchange="CZCE",
        trade_date="2015-10-15",
        variety="TC",
        contract="TC511",
        open=300.0,
        high=310.0,
        low=290.0,
        close=305.0,
        settlement=304.0,
        volume=10.0,
        open_interest=20.0,
        amount=1000.0,
        source_interface="official_czce_future_data_daily_txt",
    )

    artifacts = provider._build_storage_artifacts(series, [row], mode="direct")

    assert artifacts["contracts"][0].contract_month == "2015-11"
    assert artifacts["contracts"][0].delivery_month == "2015-11"


def test_futures_cycle_diagnostics_marks_ten_year_window_ready(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    series = FuturesSeries(
        series_id="CNF.CU.SHFE.main",
        instrument_id="CNF.CU.SHFE",
        symbol="CU0",
        series_type="main_continuous",
        source_profile="akshare_futures",
        source="akshare",
        unit="CNY/ton",
    )
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_instruments_and_series(registry["instruments"], [series])
    start = date(2015, 1, 1)
    bars = [
        FuturesBar(
            series_id=series.series_id,
            trade_date=(start + timedelta(days=36 * index)).isoformat(),
            open=100 + index,
            high=101 + index,
            low=99 + index,
            close=100 + index,
            raw_payload_hash=f"h{index}",
        )
        for index in range(110)
    ]
    storage.upsert_price_bars(bars)

    result = FuturesDiagnosticsService(
        storage,
        config.modules["commodity_market_data"],
    ).refresh_series(series.series_id)
    diagnostics = storage.get_cycle_diagnostics(series.series_id)

    assert result["diagnostics_written"] == 3
    ten_year = next(item for item in diagnostics if item["lookback_years"] == 10)
    assert ten_year["cycle_state"] != "insufficient_history"
    assert ten_year["latest_price"] == 209


def test_futures_cycle_diagnostics_as_of_uses_latest_prior_snapshot(tmp_path):
    storage = FuturesStorageManager(_research_config(tmp_path))
    storage.initialize()

    def diagnostic(as_of_date, latest_price):
        return FuturesCycleDiagnostic(
            series_id="CNF.CU.SHFE.main",
            as_of_date=as_of_date,
            lookback_years=10,
            latest_price=latest_price,
            mean_price=100.0,
            median_price=100.0,
            percentile=0.5,
            mean_deviation_pct=0.0,
            rolling_volatility=0.2,
            window_high=120.0,
            window_low=80.0,
            drawdown_from_high=-0.1,
            distance_from_low=0.2,
            cycle_state="normal",
            history_coverage_ratio=1.0,
            observation_count=100,
            min_required_observations=50,
        )

    storage.upsert_cycle_diagnostics(
        [
            diagnostic("2026-07-10", 98.0),
            diagnostic("2026-07-15", 105.0),
        ]
    )

    result = storage.get_cycle_diagnostics(
        "CNF.CU.SHFE.main",
        as_of_date="2026-07-14",
    )

    assert len(result) == 1
    assert result[0]["as_of_date"] == "2026-07-10"
    assert result[0]["latest_price"] == 98.0


def test_futures_readiness_uses_trading_calendar_expected_date(tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["coverage"]["max_stale_trading_days"] = 0
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_categories(registry["categories"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])
    FuturesCalendarService(storage, config.modules["commodity_market_data"]).seed_default_calendar(
        exchanges=["SHFE"],
        start_date="2024-06-01",
        end_date="2024-06-03",
    )
    storage.upsert_price_bars(
        [
            FuturesBar(
                series_id="CNF.CU.SHFE.main",
                trade_date="2024-05-31",
                open=10,
                high=12,
                low=9,
                close=11,
                raw_payload_hash="calendar-stale",
                source="exchange_official",
                source_profile="exchange_official",
                source_mode="direct",
            )
        ]
    )

    payload = FuturesReadinessService(storage, config.modules["commodity_market_data"]).build()
    cu_payload = next(item for item in payload["series"] if item["series_id"] == "CNF.CU.SHFE.main")

    assert cu_payload["latest_expected_trade_date"] == "2024-06-03"
    assert "stale_latest_bar" in cu_payload["warnings"]
    assert cu_payload["calendar_source_profile"] == "estimated_weekday_calendar"


def test_futures_exposure_mapping_returns_structured_rows(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_exposure_mappings(
        [
            FuturesExposureMapping(
                mapping_id="600000.SH-copper",
                scope_type="instrument",
                scope_id="600000.SH",
                product_name="copper",
                revenue_series_id="CNF.CU.SHFE.main",
                cost_series_ids=["CNF.AL.SHFE.main"],
                spread_ids=["alumina_spread"],
                direction="positive",
            )
        ]
    )

    rows = storage.get_exposure_mappings(scope_type="instrument", scope_id="600000.SH")

    assert rows[0]["revenue_series_id"] == "CNF.CU.SHFE.main"
    assert rows[0]["cost_series_ids"] == ["CNF.AL.SHFE.main"]


def test_akshare_futures_provider_normalizes_fixture(monkeypatch, tmp_path):
    config = _research_config(tmp_path)

    class FakeAkshare:
        @staticmethod
        def futures_zh_daily_sina(symbol):
            assert symbol == "CU0"
            return pd.DataFrame(
                [
                    {
                        "date": "2020-01-02",
                        "open": 10,
                        "high": 12,
                        "low": 9,
                        "close": 11,
                        "settlement": 10.8,
                        "volume": 100,
                        "open_interest": 500,
                        "amount": 1080.0,
                    }
                ]
            )

    monkeypatch.setattr(
        "research.providers.akshare_futures.load_akshare",
        lambda mode: FakeAkshare(),
    )
    provider = AkshareFuturesMarketDataProvider(config)
    series = FuturesSeries(
        series_id="CNF.CU.SHFE.main",
        instrument_id="CNF.CU.SHFE",
        symbol="CU0",
        series_type="main_continuous",
        source_profile="akshare_futures",
        source="akshare",
        unit="CNY/ton",
    )

    bars = provider._fetch_daily_bars_sync(series, None, None, "direct")

    assert len(bars) == 1
    assert bars[0].trade_date == "2020-01-02"
    assert bars[0].quality_flag == "ok"
    assert bars[0].source_interface == "futures_zh_daily_sina"


def test_akshare_futures_provider_marks_incomplete_bar_partial(monkeypatch, tmp_path):
    config = _research_config(tmp_path)

    class FakeAkshare:
        @staticmethod
        def futures_zh_daily_sina(symbol):
            assert symbol == "CU0"
            return pd.DataFrame(
                [
                    {
                        "date": "2020-01-02",
                        "open": 10,
                        "high": 12,
                        "low": 9,
                        "close": 11,
                        "volume": 100,
                    }
                ]
            )

    monkeypatch.setattr(
        "research.providers.akshare_futures.load_akshare",
        lambda mode: FakeAkshare(),
    )
    provider = AkshareFuturesMarketDataProvider(config)
    series = FuturesSeries(
        series_id="CNF.CU.SHFE.main",
        instrument_id="CNF.CU.SHFE",
        symbol="CU0",
        series_type="main_continuous",
        source_profile="akshare_futures",
        source="akshare",
        unit="CNY/ton",
    )

    bars = provider._fetch_daily_bars_sync(series, None, None, "direct")

    assert len(bars) == 1
    assert bars[0].trade_date == "2020-01-02"
    assert bars[0].quality_flag == "partial"
    assert bars[0].source_interface == "futures_zh_daily_sina"


def test_dce_official_zero_ohlc_with_settlement_gets_specific_quality_flag():
    row = OfficialFuturesContractBar(
        exchange="DCE",
        trade_date="2005-05-11",
        variety="B",
        contract="B0505",
        open=0.0,
        high=0.0,
        low=0.0,
        close=2997.0,
        settlement=2997.0,
        volume=0.0,
        open_interest=0.0,
        amount=0.0,
        source_interface="official_dce_day_quotes",
        raw_payload={"open": "0", "high": "0", "low": "0", "close": "2997", "clearPrice": "2997"},
    )

    assert _bar_quality_flag(row) == "official_zero_ohlc_with_settlement"
    assert (
        _quality_flag(
            row.open,
            row.high,
            row.low,
            row.close,
            settlement=row.settlement,
            volume=row.volume,
            open_interest=row.open_interest,
            amount=row.amount,
        )
        == "official_zero_ohlc_with_settlement"
    )


def _shfe_untraded_settlement_row(**overrides: object) -> OfficialFuturesContractBar:
    payload = {
        "exchange": "SHFE",
        "trade_date": "2026-09-14",
        "variety": "WR",
        "contract": "WR2701",
        "open": None,
        "high": None,
        "low": None,
        "close": 3394.0,
        "settlement": 3394.0,
        "volume": 0.0,
        "open_interest": 38.0,
        "amount": 0.0,
        "source_interface": "official_shfe_daily_kx_dat",
        "raw_payload": {
            "PRODUCTGROUPID": "wr",
            "DELIVERYMONTH": "2701",
            "OPENPRICE": "",
            "HIGHESTPRICE": "",
            "LOWESTPRICE": "",
            "CLOSEPRICE": 3394,
            "SETTLEMENTPRICE": 3394,
            "VOLUME": 0,
            "OPENINTEREST": 38,
            "TURNOVER": 0,
        },
        "warnings": ["amount_unit_exchange_reported", "missing_price_field"],
    }
    payload.update(overrides)
    return OfficialFuturesContractBar(**payload)


def test_shfe_official_untraded_empty_ohlc_with_settlement_gets_specific_quality_flag():
    row = _shfe_untraded_settlement_row()

    assert _bar_quality_flag(row) == "official_untraded_with_settlement"
    assert (
        _quality_flag(
            row.open,
            row.high,
            row.low,
            row.close,
            settlement=row.settlement,
            volume=row.volume,
            open_interest=row.open_interest,
            amount=row.amount,
        )
        == "partial"
    )


@pytest.mark.parametrize(
    "overrides",
    [
        {"volume": None},
        {"settlement": None},
        {"close": None, "settlement": 3394.0},
        {"close": 3394.0, "settlement": 3400.0},
        {"open_interest": None},
        {"open": 3394.0, "high": None, "low": None},
        {"warnings": ["amount_unit_exchange_reported", "missing_price_field", "parser_truncated"]},
    ],
)
def test_official_untraded_quality_flag_rejects_empty_or_inconsistent_rows(overrides):
    row = _shfe_untraded_settlement_row(**overrides)

    assert _bar_quality_flag(row) != "official_untraded_with_settlement"
    assert _bar_quality_flag(row) in {"partial", "missing_close"}


def test_official_futures_provider_parses_shfe_untraded_settlement_row(tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"]}
    }
    provider = OfficialFuturesMarketDataProvider(config)
    series = FuturesSeries(
        series_id="CNF.WR.SHFE.main",
        instrument_id="CNF.WR.SHFE",
        symbol="WR0",
        series_type="main_continuous",
        source_profile="exchange_official",
        source="exchange_official",
        unit="CNY/ton",
    )

    rows = provider._parse_shfe_payload(
        {
            "o_curinstrument": [
                {
                    "PRODUCTGROUPID": "wr",
                    "PRODUCTID": "wr_f",
                    "PRODUCTNAME": "线材",
                    "DELIVERYMONTH": "2701",
                    "OPENPRICE": "",
                    "HIGHESTPRICE": "",
                    "LOWESTPRICE": "",
                    "CLOSEPRICE": 3394,
                    "SETTLEMENTPRICE": 3394,
                    "VOLUME": 0,
                    "OPENINTEREST": 38,
                    "TURNOVER": 0,
                }
            ]
        },
        trade_date="2026-09-14",
        exchange="SHFE",
    )
    artifacts = provider.build_series_artifacts_from_contract_rows(
        series,
        rows,
        mode="direct",
    )
    bar = artifacts["series_bars"][0]

    assert rows[0].volume == 0.0
    assert rows[0].open is None
    assert rows[0].close == 3394.0
    assert rows[0].settlement == 3394.0
    assert "missing_price_field" in rows[0].warnings
    assert bar.quality_flag == "official_untraded_with_settlement"
    assert bar.volume == 0.0
    assert bar.close == 3394.0


def test_official_futures_provider_parses_shfe_and_selects_main_contract(tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"]}
    }
    provider = OfficialFuturesMarketDataProvider(config)
    series = FuturesSeries(
        series_id="CNF.CU.SHFE.main",
        instrument_id="CNF.CU.SHFE",
        symbol="CU0",
        series_type="main_continuous",
        source_profile="exchange_official",
        source="exchange_official",
        unit="CNY/ton",
    )

    rows = provider._parse_shfe_payload(
        {
            "o_curinstrument": [
                {
                    "PRODUCTGROUPID": "cu",
                    "DELIVERYMONTH": "2407",
                    "OPENPRICE": "10",
                    "HIGHESTPRICE": "12",
                    "LOWESTPRICE": "9",
                    "CLOSEPRICE": "11",
                    "SETTLEMENTPRICE": "10.5",
                    "VOLUME": "100",
                    "OPENINTEREST": "200",
                    "TURNOVER": "1234",
                },
                {
                    "PRODUCTGROUPID": "cu",
                    "DELIVERYMONTH": "2408",
                    "OPENPRICE": "20",
                    "HIGHESTPRICE": "22",
                    "LOWESTPRICE": "19",
                    "CLOSEPRICE": "21",
                    "SETTLEMENTPRICE": "20.5",
                    "VOLUME": "150",
                    "OPENINTEREST": "300",
                    "TURNOVER": "5678",
                },
                {
                    "PRODUCTGROUPID": "AGEFP",
                    "PRODUCTNAME": "白银期转现",
                    "DELIVERYMONTH": "2408",
                    "OPENPRICE": "1",
                    "HIGHESTPRICE": "1",
                    "LOWESTPRICE": "1",
                    "CLOSEPRICE": "1",
                    "SETTLEMENTPRICE": "1",
                    "VOLUME": "1",
                    "OPENINTEREST": "1",
                    "TURNOVER": "1",
                },
            ]
        },
        trade_date="2024-06-03",
        exchange="SHFE",
    )

    artifacts = provider._build_storage_artifacts(series, rows, mode="direct")
    bars = artifacts["series_bars"]

    assert {row.variety for row in rows} == {"CU"}
    assert len(bars) == 1
    assert len(artifacts["contracts"]) == 2
    assert len(artifacts["contract_bars"]) == 2
    assert len(artifacts["mappings"]) == 1
    assert bars[0].source_profile == "exchange_official"
    assert bars[0].source_interface == "official_shfe_daily_kx_dat"
    assert bars[0].close == 21
    assert bars[0].metadata["underlying_contract"] == "CU2408"
    assert bars[0].metadata["underlying_contract_id"] == "CNF.CU.SHFE.CU2408"
    assert bars[0].metadata["construction_method"] == "official_open_interest_main"
    assert artifacts["mappings"][0].contract_id == "CNF.CU.SHFE.CU2408"


def test_official_futures_provider_excludes_ine_tas_rows_from_contract_artifacts(tmp_path):
    provider = OfficialFuturesMarketDataProvider(_research_config(tmp_path))
    rows = provider._parse_shfe_payload(
        {
            "o_curinstrument": [
                {
                    "PRODUCTGROUPID": "sc",
                    "PRODUCTID": "sc_f",
                    "PRODUCTNAME": "原油",
                    "DELIVERYMONTH": "2610",
                    "OPENPRICE": "547",
                    "HIGHESTPRICE": "557.9",
                    "LOWESTPRICE": "543.6",
                    "CLOSEPRICE": "553.5",
                    "SETTLEMENTPRICE": "550.6",
                    "VOLUME": "46990",
                    "OPENINTEREST": "31188",
                },
                {
                    "PRODUCTGROUPID": "sc_tas",
                    "PRODUCTID": "sc_tas",
                    "PRODUCTNAME": "原油TAS",
                    "DELIVERYMONTH": "2610",
                    "CLOSEPRICE": "0",
                },
            ]
        },
        trade_date="2026-08-13",
        exchange="INE",
    )
    series = FuturesSeries(
        series_id="CNF.SC.INE.main",
        instrument_id="CNF.SC.INE",
        symbol="SC0",
        series_type="main_continuous",
        source_profile="exchange_official",
        source="exchange_official",
        unit="CNY/barrel",
    )

    artifacts = provider._build_storage_artifacts(series, rows, mode="direct")

    assert [(row.variety, row.contract, row.close) for row in rows] == [
        ("SC", "SC2610", 553.5)
    ]
    assert len(artifacts["contracts"]) == 1
    assert len(artifacts["contract_bars"]) == 1
    assert artifacts["contract_bars"][0].contract_id == "CNF.SC.INE.SC2610"
    assert artifacts["series_bars"][0].close == 553.5


def test_official_futures_provider_filters_shfe_ine_mixed_payload_by_root_exchange(tmp_path, monkeypatch):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE", "INE"]}
    }
    config.modules["commodity_market_data"]["master_data_discovery"] = {
        "enabled": True,
        "adapters": {
            "INE": {
                "enabled": True,
                "category_rules": {
                    "energy": ["sc", "lu", "ec"],
                    "rubber": ["nr"],
                    "nonferrous": ["bc"],
                },
            }
        },
    }
    provider = OfficialFuturesMarketDataProvider(config)
    payload = {
        "o_curinstrument": [
            {"PRODUCTGROUPID": "cu", "DELIVERYMONTH": "2407", "CLOSEPRICE": "11"},
            {"PRODUCTGROUPID": "sc", "DELIVERYMONTH": "2407", "CLOSEPRICE": "21"},
            {"PRODUCTGROUPID": "bc", "DELIVERYMONTH": "2407", "CLOSEPRICE": "31"},
            {"PRODUCTGROUPID": "ec", "DELIVERYMONTH": "2407", "CLOSEPRICE": "41"},
        ]
    }
    monkeypatch.setattr(
        provider,
        "_request_exchange_payload",
        lambda session, exchange, trade_date: payload,
    )

    shfe_rows = provider._fetch_exchange_contract_bars(object(), "SHFE", "2024-06-03")
    ine_rows = provider._fetch_exchange_contract_bars(object(), "INE", "2024-06-03")

    assert [row.variety for row in shfe_rows] == ["CU"]
    assert {row.variety for row in ine_rows} == {"BC", "EC", "SC"}
    assert {row.exchange for row in ine_rows} == {"INE"}


def test_official_futures_provider_parses_domestic_exchange_fixtures(tmp_path):
    provider = OfficialFuturesMarketDataProvider(_research_config(tmp_path))

    dce = provider._parse_dce_payload(
        {
            "data": [
                {
                    "variety": "铁矿石",
                    "contractId": "I2409",
                    "open": "800",
                    "high": "810",
                    "low": "790",
                    "close": "805",
                    "clearPrice": "803",
                    "volumn": "1000",
                    "openInterest": "2000",
                    "turnover": "123456",
                }
            ]
        },
        trade_date="2024-06-03",
    )
    dce_closed = provider._parse_dce_payload(
        {
            "data": [
                {
                    "variety": "总计",
                    "contractId": None,
                    "open": None,
                    "high": None,
                    "low": None,
                    "close": None,
                    "clearPrice": None,
                    "volumn": 0,
                    "openInterest": 0,
                    "turnover": None,
                }
            ]
        },
        trade_date="2024-06-08",
    )
    gfex = provider._parse_gfex_payload(
        {
            "data": [
                {
                    "variety": "工业硅",
                    "varietyOrder": "si",
                    "delivMonth": "2409",
                    "open": "12000",
                    "high": "12100",
                    "low": "11900",
                    "close": "12050",
                    "clearPrice": "12040",
                    "volumn": "100",
                    "openInterest": "200",
                    "turnover": "1000",
                }
            ]
        },
        trade_date="2024-06-03",
    )
    czce = provider._parse_czce_text(
        "合约|昨结算|今开盘|最高价|最低价|今收盘|今结算|涨跌1|涨跌2|成交量|空盘量|增减量|成交额\n"
        "TA409|5000|5010|5020|4990|5015|5008|1|2|123|456|7|890",
        trade_date="2024-06-03",
    )

    assert dce[0].contract == "I2409"
    assert dce[0].source_interface == "official_dce_day_quotes"
    assert dce_closed == []
    assert gfex[0].contract == "SI2409"
    assert gfex[0].source_interface == "official_gfex_ti_day_quotes"
    assert czce[0].contract == "TA409"
    assert czce[0].volume == 123
    assert czce[0].source_interface == "official_czce_future_data_daily_txt"


def test_official_futures_provider_dce_direct_uses_futures_trade_type(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["DCE"],
            "dce_browser": {"enabled": False},
        }
    }
    provider = OfficialFuturesMarketDataProvider(config)
    captured = {}

    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {"success": True, "data": []}

    def fake_post(url, *, session, tls_config, json, timeout):
        captured["url"] = url
        captured["json"] = json
        return Response()

    monkeypatch.setattr("research.providers.official_futures.request_post", fake_post)

    payload = provider._request_exchange_payload(None, "DCE", "2024-06-03")

    assert payload["data"] == []
    assert captured["json"]["tradeType"] == "0"
    assert captured["json"]["statisticsType"] == 0
    assert captured["json"]["lang"] is None


def test_official_futures_provider_parses_dce_contract_info_specs(tmp_path):
    provider = OfficialFuturesMarketDataProvider(_research_config(tmp_path))

    specs = provider._parse_dce_contract_info_payload(
        {
            "data": [
                {
                    "contractId": "BZ2601",
                    "variety": "纯苯",
                    "varietyOrder": "BZ",
                    "unit": "5",
                    "tick": "1",
                    "startTradeDate": "20250630",
                    "endTradeDate": "20260114",
                    "endDeliveryDate": "20260120",
                },
                {
                    "contractId": "BZ2602",
                    "variety": "纯苯",
                    "varietyOrder": "BZ",
                    "unit": "5",
                    "tick": "1",
                },
            ]
        }
    )

    assert set(specs) == {"BZ"}
    assert specs["BZ"].name == "纯苯"
    assert specs["BZ"].contract_multiplier == 5
    assert specs["BZ"].tick_size == 1
    assert specs["BZ"].unit == ""
    assert specs["BZ"].source_interface == "official_dce_contract_info"
    assert "dce_contract_info_unit_is_contract_trading_unit_not_quote_unit" in specs["BZ"].evidence["source_limitations"]


def test_official_futures_provider_gfex_uses_ajax_headers(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["GFEX"],
        }
    }
    provider = OfficialFuturesMarketDataProvider(config)
    captured = {}

    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {"code": "0", "data": []}

    def fake_post(url, *, session, tls_config, data, headers, timeout):
        captured["url"] = url
        captured["data"] = data
        captured["headers"] = headers
        captured["session_headers"] = dict(session.headers)
        return Response()

    monkeypatch.setattr("research.providers.official_futures.request_post", fake_post)

    payload = provider._request_exchange_payload(None, "GFEX", "2024-06-12")

    assert payload["data"] == []
    assert captured["url"].endswith("/u/interfacesWebTiDayQuotes/loadList")
    assert captured["data"] == {"trade_date": "20240612", "trade_type": "0", "variety": ""}
    assert captured["headers"]["X-Requested-With"] == "XMLHttpRequest"
    assert captured["headers"]["Origin"] == "http://www.gfex.com.cn"
    assert captured["session_headers"]["Referer"] == "http://www.gfex.com.cn/gfex/rihq/hqsj_tjsj.shtml"


def test_official_futures_provider_gfex_challenge_retry_survives_prior_generic_error(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["GFEX"],
            "retry_attempts": 2,
            "retry_backoff_seconds": 0,
            "request_interval_seconds_by_exchange": {"GFEX": 0},
            "challenge_retry_attempts_by_exchange": {"GFEX": 3},
            "challenge_backoff_seconds_by_exchange": {"GFEX": 0},
        }
    }
    provider = OfficialFuturesMarketDataProvider(config)
    calls = {"count": 0}

    class Response:
        def __init__(self, *, status_code=200, headers=None, payload=None, text=""):
            self.status_code = status_code
            self.headers = headers or {}
            self._payload = payload or {}
            self.text = text

        def raise_for_status(self):
            if self.status_code >= 400 and self.status_code != 567:
                raise requests.HTTPError(f"{self.status_code} error")

        def json(self):
            return self._payload

    def fake_post(url, *, session, tls_config, data, headers, timeout):
        calls["count"] += 1
        if calls["count"] == 1:
            raise requests.ConnectionError("connection reset")
        if calls["count"] == 2:
            return Response(
                status_code=567,
                headers={"content-type": "text/html; charset=UTF-8"},
                text="<html>challenge</html>",
            )
        return Response(status_code=200, payload={"code": "0", "data": [{"variety": "SI"}]})

    monkeypatch.setattr("research.providers.official_futures.request_post", fake_post)

    payload = provider._request_exchange_payload(None, "GFEX", "2023-08-11")

    assert calls["count"] == 3
    assert payload["data"] == [{"variety": "SI"}]


def test_official_futures_provider_uses_exchange_specific_request_interval(tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["SHFE", "GFEX"],
            "request_interval_seconds": 0.05,
            "request_interval_seconds_by_exchange": {"DCE": 1.0, "GFEX": 0.9},
            "challenge_retry_attempts_by_exchange": {"GFEX": 3},
            "challenge_backoff_seconds_by_exchange": {"GFEX": 10},
            "rate_limit_retry_attempts_by_exchange": {"DCE": 3},
            "rate_limit_backoff_seconds_by_exchange": {"DCE": 60},
            "batch_pause_every_requests_by_exchange": {"DCE": 100, "GFEX": 180},
            "batch_pause_seconds_by_exchange": {"DCE": 60, "GFEX": 10},
        }
    }

    provider = OfficialFuturesMarketDataProvider(config)

    assert provider._request_interval_for_exchange("DCE") == 1.0
    assert provider._request_interval_for_exchange("GFEX") == 0.9
    assert provider._request_interval_for_exchange("SHFE") == 0.05
    assert provider._challenge_retry_attempts_for_exchange("GFEX") == 3
    assert provider._challenge_retry_attempts_for_exchange("SHFE") == 0
    assert provider._challenge_backoff_for_exchange("GFEX") == 10
    assert provider._rate_limit_retry_attempts_for_exchange("DCE") == 3
    assert provider._rate_limit_backoff_for_exchange("DCE") == 60
    assert provider.batch_pause_every_requests_by_exchange["DCE"] == 100
    assert provider.batch_pause_seconds_by_exchange["DCE"] == 60
    assert provider.batch_pause_every_requests_by_exchange["GFEX"] == 180
    assert provider.batch_pause_seconds_by_exchange["GFEX"] == 10


def test_official_futures_provider_dce_rate_limit_uses_exchange_backoff(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["DCE"],
            "retry_attempts": 2,
            "retry_backoff_seconds": 0,
            "request_interval_seconds_by_exchange": {"DCE": 0},
            "rate_limit_retry_attempts_by_exchange": {"DCE": 2},
            "rate_limit_backoff_seconds_by_exchange": {"DCE": 60},
            "dce_browser": {"enabled": False},
        }
    }
    provider = OfficialFuturesMarketDataProvider(config)
    calls = {"count": 0}
    sleeps = []

    class Response:
        def __init__(self, payload):
            self._payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self._payload

    def fake_post(url, *, session, tls_config, json, timeout):
        calls["count"] += 1
        if calls["count"] == 1:
            return Response({"success": False, "msg": "访问过于频繁，请稍后访问！"})
        return Response({"success": True, "data": []})

    monkeypatch.setattr("research.providers.official_futures.request_post", fake_post)
    monkeypatch.setattr("research.providers.official_futures.time.sleep", lambda seconds: sleeps.append(seconds))

    payload = provider._request_exchange_payload(None, "DCE", "2024-06-03")

    assert payload["success"] is True
    assert calls["count"] == 2
    assert sleeps == [60]
    metrics = provider.snapshot_metrics()["DCE"]
    assert metrics["rate_limit_count"] == 1
    assert metrics["rate_limit_backoff_seconds"] == 60


def test_official_futures_provider_metrics_snapshot(tmp_path):
    config = _research_config(tmp_path)
    provider = OfficialFuturesMarketDataProvider(config)

    provider._increment_metric("GFEX", "challenge_count", 1)
    provider._increment_metric("GFEX", "batch_pause_seconds", 20)

    snapshot = provider.snapshot_metrics()
    assert snapshot["GFEX"]["challenge_count"] == 1
    assert snapshot["GFEX"]["batch_pause_seconds"] == 20


def test_official_futures_provider_detects_gfex_html_challenge(tmp_path):
    config = _research_config(tmp_path)
    provider = OfficialFuturesMarketDataProvider(config)
    response = requests.Response()
    response.status_code = 567
    response.headers["content-type"] = "text/html; charset=UTF-8"
    response._content = b"<!doctype html><html lang=zh-CN></html>"

    assert provider._is_challenge_response(response) is True
    assert provider._is_retryable_challenge(
        OfficialFuturesSourceUnavailable("gfex_html_challenge http_status=567")
    ) is True


def test_official_futures_provider_dce_uses_browser_client(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["DCE"],
            "dce_browser": {"enabled": True, "settle_seconds": 0},
        }
    }
    calls = []

    class FakeDceBrowserClient:
        def __init__(self, cfg):
            calls.append(("init", cfg))
            self.closed = False

        def fetch_day_quotes_payload(self, trade_date):
            calls.append(("fetch", trade_date))
            return {
                "success": True,
                "data": [
                    {
                        "variety": "铁矿石",
                        "contractId": "i2409",
                        "open": "800",
                        "high": "810",
                        "low": "790",
                        "close": "805",
                        "clearPrice": "803",
                        "volumn": "1000",
                        "openInterest": "2000",
                        "turnover": "123456",
                    }
                ],
            }

        def close(self):
            calls.append(("close", None))
            self.closed = True

    monkeypatch.setattr("research.providers.official_futures.DceOfficialBrowserClient", FakeDceBrowserClient)
    provider = OfficialFuturesMarketDataProvider(config)

    result = provider.probe_exchange_trading_day("DCE", "2024-06-03")
    provider.close()

    assert result.status == "trading"
    assert result.is_trading_day is True
    assert result.row_count == 1
    assert calls == [
        ("init", {"enabled": True, "settle_seconds": 0}),
        ("fetch", "20240603"),
        ("close", None),
    ]


def test_official_futures_provider_reuses_dce_payload_across_phases(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["DCE"],
            "request_interval_seconds_by_exchange": {"DCE": 0},
            "dce_browser": {"enabled": True},
        }
    }
    calls = []
    payload = {
        "success": True,
        "data": [{
            "variety": "铁矿石",
            "contractId": "i2409",
            "open": "800",
            "high": "810",
            "low": "790",
            "close": "805",
            "clearPrice": "803",
            "volumn": "1000",
            "openInterest": "2000",
            "turnover": "123456",
        }],
    }

    class FakeDceBrowserClient:
        def fetch_day_quotes_payload(self, trade_date):
            calls.append(trade_date)
            return payload

        def close(self):
            return None

    provider = OfficialFuturesMarketDataProvider(config)
    monkeypatch.setattr(provider, "_get_dce_browser_client", lambda: FakeDceBrowserClient())
    try:
        probe = provider.probe_exchange_trading_day("DCE", "2024-06-03")
        rows = provider.fetch_exchange_contract_bars_sync("DCE", "2024-06-03")
    finally:
        provider.close()

    assert probe.status == "trading"
    assert len(rows) == 1
    assert calls == ["20240603"]
    metrics = provider.snapshot_metrics()["DCE"]
    assert metrics["dce_payload_request_count"] == 1
    assert metrics["dce_payload_cache_hit_count"] == 1


def test_official_futures_provider_dce_browser_failure_has_no_outer_retry(
    monkeypatch,
    tmp_path,
):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["DCE"],
            "retry_attempts": 3,
            "rate_limit_retry_attempts_by_exchange": {"DCE": 2},
            "rate_limit_backoff_seconds_by_exchange": {"DCE": 60},
            "dce_browser": {"enabled": True},
        }
    }
    calls = {"count": 0}
    sleeps = []

    class FakeDceBrowserClient:
        def fetch_day_quotes_payload(self, trade_date):
            calls["count"] += 1
            raise OfficialFuturesSourceUnavailable(
                "official DCE dayQuotes proxy route rate limited"
            )

    provider = OfficialFuturesMarketDataProvider(config)
    monkeypatch.setattr(provider, "_get_dce_browser_client", lambda: FakeDceBrowserClient())
    monkeypatch.setattr("research.providers.official_futures.time.sleep", lambda seconds: sleeps.append(seconds))

    with pytest.raises(OfficialFuturesSourceUnavailable, match="proxy route rate limited"):
        provider._request_exchange_payload(None, "DCE", "2024-06-03")

    assert calls["count"] == 1
    assert sleeps == []


def test_dce_browser_client_resolves_chrome_path_precedence(monkeypatch):
    monkeypatch.setattr("research.providers.official_futures._default_dce_chrome_path", lambda: "/opt/google/chrome/chrome")
    monkeypatch.delenv("QUOTE_DCE_CHROME_PATH", raising=False)

    assert DceOfficialBrowserClient({}).browser_executable_path == "/opt/google/chrome/chrome"

    monkeypatch.setenv("QUOTE_DCE_CHROME_PATH", "/env/chrome")
    assert DceOfficialBrowserClient({}).browser_executable_path == "/env/chrome"
    assert DceOfficialBrowserClient({"browser_executable_path": "/cfg/chrome"}).browser_executable_path == "/cfg/chrome"


def test_dce_browser_ignores_proxy_user_agent_placeholder():
    assert DceOfficialBrowserClient._is_usable_browser_user_agent("_") is False
    assert DceOfficialBrowserClient._is_usable_browser_user_agent(
        "Mozilla/5.0 Chrome/123.0 Safari/537.36"
    ) is True


def test_dce_browser_installs_proxy_lease_cookies_with_cdp(monkeypatch):
    calls = []

    class FakePage:
        async def send(self, command):
            calls.append(command)
            return True

    fake_network = types.SimpleNamespace(
        set_cookie=lambda **kwargs: kwargs,
    )
    monkeypatch.setitem(
        sys.modules,
        "nodriver",
        types.SimpleNamespace(cdp=types.SimpleNamespace(network=fake_network)),
    )
    client = DceOfficialBrowserClient({"evaluate_timeout_seconds": 1})

    asyncio.run(
        client._install_proxy_lease_cookies(
            FakePage(),
            "nid18=session-value; nid18_create_time=timestamp-value",
        )
    )

    assert calls == [
        {"name": "nid18", "value": "session-value", "url": "http://www.dce.com.cn"},
        {
            "name": "nid18_create_time",
            "value": "timestamp-value",
            "url": "http://www.dce.com.cn",
        },
    ]


def test_dce_virtual_display_disables_displayfd_and_restores_env(monkeypatch):
    events = []

    class FakeDisplay:
        def __init__(self, *, visible, size, retries, extra_args):
            events.append(
                {
                    "phase": "init",
                    "visible": visible,
                    "size": size,
                    "retries": retries,
                    "extra_args": extra_args,
                    "displayfd": os.environ.get("PYVIRTUALDISPLAY_DISPLAYFD"),
                }
            )
            self.new_display_var = ":99"

        def start(self):
            events.append(
                {
                    "phase": "start",
                    "displayfd": os.environ.get("PYVIRTUALDISPLAY_DISPLAYFD"),
                }
            )

    monkeypatch.setitem(sys.modules, "pyvirtualdisplay", types.SimpleNamespace(Display=FakeDisplay))
    monkeypatch.delenv("PYVIRTUALDISPLAY_DISPLAYFD", raising=False)

    client = DceOfficialBrowserClient(
        {
            "virtual_display": True,
            "display_size": [1280, 720],
            "xvfb_retries": 2,
            "xvfb_extra_args": ["-noreset"],
        }
    )
    client._start_virtual_display_if_needed()

    assert events == [
        {
            "phase": "init",
            "visible": False,
            "size": (1280, 720),
            "retries": 2,
            "extra_args": ["-noreset"],
            "displayfd": "0",
        },
        {"phase": "start", "displayfd": "0"},
    ]
    assert os.environ.get("PYVIRTUALDISPLAY_DISPLAYFD") is None


def test_official_futures_failure_classification_marks_network_and_antibot():
    network = classify_official_futures_failure("[Errno 101] Network is unreachable")
    assert network.category == "network_unreachable"
    assert network.suspected_local_ip_risk_control is True

    antibot = classify_official_futures_failure("HTTP 403 Forbidden access denied by WAF")
    assert antibot.category == "possible_anti_bot_or_ip_risk_control"
    assert antibot.suspected_local_ip_risk_control is True

    challenge = classify_official_futures_failure("567 Server Error: Unknown Status for url")
    assert challenge.category == "possible_anti_bot_or_ip_risk_control"
    assert challenge.suspected_local_ip_risk_control is True

    no_report = classify_official_futures_failure(
        "404 Client Error: Not Found for url: https://example.test/kx20140315.dat"
    )
    assert no_report.category == "official_not_found_or_no_report"
    assert no_report.suspected_local_ip_risk_control is False


def test_futures_smoke_writes_failure_report_on_exception(tmp_path):
    from scripts.dev_validation.validate_futures_market_data_smoke import build_parser, write_failure_report

    output_path = tmp_path / "smoke_failure.json"
    args = build_parser().parse_args(
        [
            "--series-ids",
            "CNF.CU.SHFE.main",
            "--start-date",
            "bad-date",
            "--end-date",
            "2024-06-03",
            "--db-path",
            str(tmp_path / "smoke.db"),
            "--output-path",
            str(output_path),
        ]
    )
    write_failure_report(args, ValueError("bad date fixture"))

    payload = json.loads(output_path.read_text(encoding="utf-8"))
    assert payload["status"] == "failed"
    assert payload["exception_type"] == "ValueError"
    assert payload["start_date"] == "bad-date"


def _official_contract_row(
    *,
    exchange: str = "SHFE",
    trade_date: str = "2024-06-03",
    variety: str = "CU",
    contract: str = "CU2407",
    close: float = 11,
    open_interest: float = 200,
    raw_payload: dict | None = None,
    warnings: list[str] | None = None,
) -> OfficialFuturesContractBar:
    return OfficialFuturesContractBar(
        exchange=exchange,
        trade_date=trade_date,
        variety=variety,
        contract=contract,
        open=10,
        high=12,
        low=9,
        close=close,
        settlement=10.5,
        volume=100,
        open_interest=open_interest,
        amount=1234,
        source_interface="official_shfe_daily_kx_dat",
        raw_payload=raw_payload or {"contract": contract},
        warnings=list(warnings or []),
    )


def _seed_verified_calendar(
    storage: FuturesStorageManager,
    *,
    exchange: str = "SHFE",
    trade_date: str = "2024-06-03",
) -> None:
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange=exchange,
            trade_date=trade_date,
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])


def _seed_dce_iron_ore_master(storage: FuturesStorageManager) -> None:
    storage.upsert_instruments_and_series(
        [
            FuturesInstrument(
                instrument_id="CNF.I.DCE",
                symbol="I",
                name="DCE Iron Ore",
                exchange="DCE",
                category="ferrous",
                currency="CNY",
                unit="CNY/ton",
                priority="P0",
                active=True,
                source_profiles=["configured_seed"],
                metadata={},
            )
        ],
        [
            FuturesSeries(
                series_id="CNF.I.DCE.main",
                instrument_id="CNF.I.DCE",
                symbol="I.main",
                series_type="main_continuous",
                source_profile="exchange_official",
                source="exchange_official",
                source_mode="direct",
                source_interface="official_dce_daily_contract_fanout",
                construction_method="exchange_main_continuous",
                currency="CNY",
                unit="CNY/ton",
                priority="P0",
                active=True,
                metadata={},
            )
        ],
    )


@pytest.mark.asyncio
async def test_futures_market_data_sync_writes_fixture_bars(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    storage.initialize()
    _seed_verified_calendar(storage, trade_date="2020-01-02")

    async def fake_fetch_daily_bars(self, series, *, start_date=None, end_date=None, mode="direct"):
        return [
            FuturesBar(
                series_id=series.series_id,
                trade_date="2020-01-02",
                open=10,
                high=12,
                low=9,
                close=11,
                raw_payload_hash=f"{series.series_id}:2020-01-02",
                source="akshare",
                source_mode=mode,
                source_profile=series.source_profile,
                source_interface=series.source_interface,
            )
        ]

    monkeypatch.setattr(
        "research.providers.akshare_futures.AkshareFuturesMarketDataProvider.fetch_daily_bars",
        fake_fetch_daily_bars,
    )

    series_id = "CNF.CU.SHFE.main"
    result = await FuturesMarketDataSyncService(storage, config).sync(
        series_ids=[series_id],
        start_date="2020-01-02",
        end_date="2020-01-02",
    )

    assert result["status"] == "success"
    assert result["totals"]["inserted"] == 1
    assert storage.get_price_bars(series_id)[0]["close"] == 11
    assert storage.get_cycle_diagnostics(series_id)


@pytest.mark.asyncio
async def test_futures_sync_dce_browser_request_owns_its_timeout(tmp_path):
    config = _research_config(tmp_path)
    storage = FuturesStorageManager(config)
    service = FuturesMarketDataSyncService(storage, config)
    service._request_timeout_seconds = lambda profile: 0.01

    class FakeProvider:
        dce_browser_enabled = True

        async def fetch_exchange_contract_bars(self, exchange, trade_date, *, mode="direct"):
            await asyncio.sleep(0.03)
            return [f"{exchange}:{trade_date}"]

    provider = FakeProvider()
    assert await service._fetch_official_exchange_rows(
        provider,
        "DCE",
        "2026-08-19",
        mode="direct",
    ) == ["DCE:2026-08-19"]

    provider.dce_browser_enabled = False
    with pytest.raises(asyncio.TimeoutError):
        await service._fetch_official_exchange_rows(
            provider,
            "SHFE",
            "2026-08-19",
            mode="direct",
        )


@pytest.mark.asyncio
async def test_futures_market_data_sync_uses_governed_trading_dates(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {"enabled": False},
        "akshare_futures": {"enabled": True, "timeout_seconds": 1},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_trading_calendar(
        [
            FuturesTradingCalendarDay(
                exchange="SHFE",
                trade_date=(date(2024, 6, 1) + timedelta(days=index)).isoformat(),
                is_trading_day=index >= 2,
                source_profile="exchange_official_daily_probe",
                quality_flag="backfilled_verified",
            )
            for index in range(4)
        ]
    )
    requested_dates = []

    async def fake_fetch_daily_bars(self, series, *, start_date=None, end_date=None, mode="direct"):
        requested_dates.append((start_date, end_date))
        return [
            FuturesBar(
                series_id=series.series_id,
                trade_date=start_date,
                open=10,
                high=12,
                low=9,
                close=11,
                raw_payload_hash=f"{series.series_id}:{start_date}",
                source="akshare",
                source_mode=mode,
                source_profile="akshare_futures",
                source_interface="fixture",
            )
        ]

    monkeypatch.setattr(
        "research.providers.akshare_futures.AkshareFuturesMarketDataProvider.fetch_daily_bars",
        fake_fetch_daily_bars,
    )

    result = await FuturesMarketDataSyncService(storage, config).sync(
        series_ids=["CNF.CU.SHFE.main"],
        start_date="2024-06-01",
        end_date="2024-06-04",
    )

    assert result["status"] == "success"
    assert requested_dates == [("2024-06-03", "2024-06-03"), ("2024-06-04", "2024-06-04")]
    assert result["totals"]["calendar_skipped"] == 2
    assert result["trading_day_governance"]["skipped_dates_by_exchange"]["SHFE"] == [
        "2024-06-01",
        "2024-06-02",
    ]


@pytest.mark.asyncio
async def test_futures_market_data_sync_prefers_official_source(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "preferred_order": ["exchange_official", "akshare_futures"],
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"], "timeout_seconds": 1},
        "akshare_futures": {"enabled": True, "timeout_seconds": 1},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    _seed_verified_calendar(storage)

    async def fake_official_fetch(self, exchange, trade_date, *, mode="direct"):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                warnings=["amount_unit_exchange_reported"],
            )
        ]

    async def unexpected_fallback(self, series, *, start_date=None, end_date=None, mode="direct"):
        raise AssertionError("fallback provider should not be called when official source succeeds")

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.fetch_exchange_contract_bars",
        fake_official_fetch,
    )
    monkeypatch.setattr(
        "research.providers.akshare_futures.AkshareFuturesMarketDataProvider.fetch_daily_bars",
        unexpected_fallback,
    )

    result = await FuturesMarketDataSyncService(storage, config).sync(
        series_ids=["CNF.CU.SHFE.main"],
        start_date="2024-06-03",
        end_date="2024-06-03",
    )
    rows = storage.get_price_bars("CNF.CU.SHFE.main")

    assert result["status"] == "success"
    assert result["source_selection"]["official_success"] == 1
    assert result["source_selection"]["fallback_success"] == 0
    assert result["official_fanout"]["exchange_payload_requests"] == 1
    assert result["official_fanout"]["series_artifacts_built"] == 1
    assert rows[0]["source_profile"] == "exchange_official"
    assert rows[0]["quality_flag"] == "ok"
    assert storage.get_contract("CNF.CU.SHFE.CU2407")
    contract_bar = storage.get_contract_price_bars("CNF.CU.SHFE.CU2407")[0]
    mapping = storage.list_continuous_mappings("CNF.CU.SHFE.main")[0]
    assert contract_bar["close"] == 11
    assert contract_bar["quality_flag"] == "ok"
    assert mapping["contract_id"] == "CNF.CU.SHFE.CU2407"
    assert mapping["quality_flag"] == "ok"


@pytest.mark.asyncio
async def test_futures_market_data_sync_finalizes_pre_cutoff_partial_row_at_2130(
    monkeypatch,
    tmp_path,
):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["SHFE"],
            "timeout_seconds": 1,
        },
        "akshare_futures": {"enabled": False},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])
    _seed_verified_calendar(storage, trade_date="2026-08-14")
    storage.upsert_price_bars(
        [
            FuturesBar(
                series_id="CNF.CU.SHFE.main",
                trade_date="2026-08-14",
                open=None,
                high=None,
                low=None,
                close=None,
                settlement=None,
                volume=100,
                open_interest=200,
                raw_payload_hash="intraday-partial",
                source="exchange_official",
                source_mode="direct",
                source_profile="exchange_official",
                quality_flag="partial",
                metadata={
                    "publication_state": "provisional",
                    "publication_timezone": "Asia/Shanghai",
                    "publication_cutoff": "18:00",
                },
            )
        ],
        ingestion_run_id=289,
    )

    async def fake_official_fetch(self, exchange, trade_date, *, mode="direct"):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="CU",
                contract="CU2609",
                close=11,
            )
        ]

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.fetch_exchange_contract_bars",
        fake_official_fetch,
    )
    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.close",
        lambda self: None,
    )

    result = await FuturesMarketDataSyncService(
        storage,
        config,
        now_provider=lambda: datetime(
            2026,
            8,
            14,
            21,
            30,
            tzinfo=ZoneInfo("Asia/Shanghai"),
        ),
    ).sync(
        series_ids=["CNF.CU.SHFE.main"],
        start_date="2026-08-14",
        end_date="2026-08-14",
    )
    stored = storage.get_price_bars("CNF.CU.SHFE.main")[0]
    completeness = result["exchange_completeness"]["SHFE"]

    assert result["status"] == "success"
    assert result["totals"]["changed"] == 1
    assert result["totals"]["same_source_correction_rows"] == 1
    assert completeness["finalized_latest_price_date"] == "2026-08-14"
    assert completeness["remaining_provisional_dates"] == []
    assert completeness["current_run_finalized_dates"] == ["2026-08-14"]
    assert stored["close"] == 11
    assert stored["quality_flag"] == "ok"
    assert stored["metadata"]["publication_state"] == "final"


@pytest.mark.asyncio
async def test_futures_market_data_sync_finalizes_shfe_untraded_settlement_after_cutoff(
    monkeypatch,
    tmp_path,
):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["SHFE"],
            "timeout_seconds": 1,
        },
        "akshare_futures": {"enabled": False},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])
    _seed_verified_calendar(storage, trade_date="2026-09-14")

    async def fake_official_fetch(self, exchange, trade_date, *, mode="direct"):
        return [
            _shfe_untraded_settlement_row(
                trade_date=trade_date,
                variety="CU",
                contract="CU2609",
            )
        ]

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.fetch_exchange_contract_bars",
        fake_official_fetch,
    )
    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.close",
        lambda self: None,
    )

    result = await FuturesMarketDataSyncService(
        storage,
        config,
        now_provider=lambda: datetime(
            2026,
            9,
            14,
            21,
            30,
            tzinfo=ZoneInfo("Asia/Shanghai"),
        ),
    ).sync(
        series_ids=["CNF.CU.SHFE.main"],
        start_date="2026-09-14",
        end_date="2026-09-14",
    )
    stored = storage.get_price_bars("CNF.CU.SHFE.main")[0]
    completeness = result["exchange_completeness"]["SHFE"]

    assert result["status"] == "success"
    assert completeness["status"] == "success"
    assert completeness["remaining_provisional_dates"] == []
    assert completeness["blockers"] == []
    assert stored["quality_flag"] == "official_untraded_with_settlement"
    assert stored["metadata"]["publication_state"] == "final"
    assert stored["close"] == 3394.0
    assert stored["volume"] == 0.0


@pytest.mark.asyncio
async def test_futures_market_data_sync_keeps_partial_when_post_cutoff_fetch_fails(
    monkeypatch,
    tmp_path,
):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "exchange_official": {
            "enabled": True,
            "enabled_exchanges": ["SHFE"],
            "timeout_seconds": 1,
        },
        "akshare_futures": {"enabled": False},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    registry = default_futures_registry(config.modules["commodity_market_data"])
    storage.upsert_instruments_and_series(registry["instruments"], registry["series"])
    _seed_verified_calendar(storage, trade_date="2026-08-14")
    provisional = FuturesBar(
        series_id="CNF.CU.SHFE.main",
        trade_date="2026-08-14",
        open=None,
        high=None,
        low=None,
        close=None,
        settlement=None,
        raw_payload_hash="keep-provisional",
        source="exchange_official",
        source_mode="direct",
        source_profile="exchange_official",
        quality_flag="partial",
        metadata={
            "publication_state": "provisional",
            "publication_timezone": "Asia/Shanghai",
            "publication_cutoff": "18:00",
        },
    )
    storage.upsert_price_bars([provisional], ingestion_run_id=289)

    async def failed_official_fetch(self, exchange, trade_date, *, mode="direct"):
        raise OfficialFuturesSourceUnavailable("final publication unavailable")

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.fetch_exchange_contract_bars",
        failed_official_fetch,
    )
    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.close",
        lambda self: None,
    )

    result = await FuturesMarketDataSyncService(
        storage,
        config,
        now_provider=lambda: datetime(
            2026,
            8,
            14,
            21,
            30,
            tzinfo=ZoneInfo("Asia/Shanghai"),
        ),
    ).sync(
        series_ids=["CNF.CU.SHFE.main"],
        start_date="2026-08-14",
        end_date="2026-08-14",
    )
    completeness = result["exchange_completeness"]["SHFE"]
    stored = storage.get_price_bars("CNF.CU.SHFE.main")[0]

    assert result["status"] == "partial"
    assert completeness["status"] == "partial"
    assert completeness["remaining_provisional_dates"] == ["2026-08-14"]
    assert "stale_provisional_price_coverage:SHFE:2026-08-14" in completeness["blockers"]
    assert stored["metadata"]["publication_state"] == "provisional"


@pytest.mark.asyncio
async def test_futures_market_data_sync_falls_back_after_official_unavailable(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "preferred_order": ["exchange_official", "akshare_futures"],
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"], "timeout_seconds": 1},
        "akshare_futures": {"enabled": True, "timeout_seconds": 1},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    _seed_verified_calendar(storage)

    async def failed_official_fetch(self, exchange, trade_date, *, mode="direct"):
        raise OfficialFuturesSourceUnavailable("official fixture unavailable")

    async def fake_fallback_fetch(self, series, *, start_date=None, end_date=None, mode="direct"):
        return [
            FuturesBar(
                series_id=series.series_id,
                trade_date="2024-06-03",
                open=20,
                high=22,
                low=19,
                close=21,
                raw_payload_hash=f"akshare:{series.series_id}:2024-06-03",
                source="akshare",
                source_mode=mode,
                source_profile="akshare_futures",
                source_interface="futures_zh_daily_sina",
            )
        ]

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.fetch_exchange_contract_bars",
        failed_official_fetch,
    )
    monkeypatch.setattr(
        "research.providers.akshare_futures.AkshareFuturesMarketDataProvider.fetch_daily_bars",
        fake_fallback_fetch,
    )

    result = await FuturesMarketDataSyncService(storage, config).sync(
        series_ids=["CNF.CU.SHFE.main"],
        start_date="2024-06-03",
        end_date="2024-06-03",
    )
    rows = storage.get_price_bars("CNF.CU.SHFE.main")

    assert result["status"] == "success"
    assert result["source_selection"]["official_failed"] == 1
    assert result["source_selection"]["fallback_success"] == 1
    assert result["official_fanout"]["exchange_payload_requests"] == 1
    assert result["official_fanout"]["fallback_attempts"] == 1
    assert result["series"][0]["official_status"] == "unavailable"
    assert rows[0]["source_profile"] == "akshare_futures"


@pytest.mark.asyncio
async def test_futures_market_data_sync_fans_out_one_exchange_payload(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "preferred_order": ["exchange_official", "akshare_futures"],
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"], "timeout_seconds": 1},
        "akshare_futures": {"enabled": False},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    _seed_verified_calendar(storage)
    calls = []

    async def fake_official_fetch(self, exchange, trade_date, *, mode="direct"):
        calls.append((exchange, trade_date))
        return [
            _official_contract_row(exchange=exchange, trade_date=trade_date, variety="CU", contract="CU2407", close=11),
            _official_contract_row(exchange=exchange, trade_date=trade_date, variety="AL", contract="AL2407", close=21),
        ]

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.fetch_exchange_contract_bars",
        fake_official_fetch,
    )

    result = await FuturesMarketDataSyncService(storage, config).sync(
        series_ids=["CNF.CU.SHFE.main", "CNF.AL.SHFE.main"],
        start_date="2024-06-03",
        end_date="2024-06-03",
    )

    assert result["status"] == "success"
    assert calls == [("SHFE", "2024-06-03")]
    assert result["official_fanout"]["exchange_payload_requests"] == 1
    assert result["official_fanout"]["exchange_payload_cache_hits"] == 1
    assert result["official_fanout"]["series_artifacts_built"] == 2
    assert storage.get_price_bars("CNF.CU.SHFE.main")[0]["close"] == 11
    assert storage.get_price_bars("CNF.AL.SHFE.main")[0]["close"] == 21


@pytest.mark.asyncio
async def test_futures_market_data_sync_uses_promoted_discovery_series(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"].update(_scope_module_cfg())
    config.modules["commodity_market_data"]["sources"] = {
        "preferred_order": ["exchange_official", "akshare_futures"],
        "exchange_official": {"enabled": True, "enabled_exchanges": ["GFEX"], "timeout_seconds": 1},
        "akshare_futures": {"enabled": False},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    storage.upsert_master_discoveries([
        FuturesMasterDiscoveryCandidate(
            discovery_id="GFEX:PT",
            exchange="GFEX",
            variety_symbol="PT",
            candidate_instrument_id="CNF.PT.GFEX",
            candidate_series_id="CNF.PT.GFEX.main",
            candidate_name="GFEX Platinum",
            candidate_category="precious_metal",
            candidate_currency="CNY",
            candidate_unit="CNY/gram",
            first_seen_trade_date="2026-01-02",
            last_seen_trade_date="2026-01-02",
            observed_contracts=["PT2606"],
            confidence_score=0.95,
            quality_flag="discovered_verified",
            review_status="none",
        )
    ])
    assert storage.promote_master_discovery("GFEX:PT")["status"] == "success"
    storage.upsert_trading_calendar([
        FuturesTradingCalendarDay(
            exchange="GFEX",
            trade_date="2026-01-02",
            is_trading_day=True,
            source_profile="exchange_official_daily_probe",
            quality_flag="backfilled_verified",
        )
    ])

    async def fake_official_fetch(self, exchange, trade_date, *, mode="direct"):
        return [
            _official_contract_row(
                exchange=exchange,
                trade_date=trade_date,
                variety="PT",
                contract="PT2606",
                close=280.0,
            )
        ]

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.fetch_exchange_contract_bars",
        fake_official_fetch,
    )

    result = await FuturesMarketDataSyncService(storage, config).sync(
        series_ids=["CNF.PT.GFEX.main"],
        start_date="2026-01-02",
        end_date="2026-01-02",
        dry_run=True,
    )

    assert result["status"] == "partial"
    assert result["exchange_completeness"]["GFEX"]["remaining_missing_dates"] == [
        "2026-01-02"
    ]
    assert result["scope_selection"]["series_ids"] == ["CNF.PT.GFEX.main"]
    assert result["series"][0]["series_id"] == "CNF.PT.GFEX.main"
    assert result["totals"]["would_write_price_bars"] == 1


@pytest.mark.asyncio
async def test_futures_market_data_sync_falls_back_after_official_empty(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "preferred_order": ["exchange_official", "akshare_futures"],
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"], "timeout_seconds": 1},
        "akshare_futures": {"enabled": True, "timeout_seconds": 1},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    _seed_verified_calendar(storage)

    async def fake_official_fetch(self, exchange, trade_date, *, mode="direct"):
        return [_official_contract_row(exchange=exchange, trade_date=trade_date, variety="CU", contract="CU2407")]

    async def fake_fallback_fetch(self, series, *, start_date=None, end_date=None, mode="direct"):
        return [
            FuturesBar(
                series_id=series.series_id,
                trade_date=start_date,
                open=20,
                high=22,
                low=19,
                close=21,
                raw_payload_hash=f"akshare:{series.series_id}:{start_date}",
                source="akshare",
                source_mode=mode,
                source_profile="akshare_futures",
                source_interface="futures_zh_daily_sina",
            )
        ]

    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.fetch_exchange_contract_bars",
        fake_official_fetch,
    )
    monkeypatch.setattr(
        "research.providers.akshare_futures.AkshareFuturesMarketDataProvider.fetch_daily_bars",
        fake_fallback_fetch,
    )

    result = await FuturesMarketDataSyncService(storage, config).sync(
        series_ids=["CNF.AL.SHFE.main"],
        start_date="2024-06-03",
        end_date="2024-06-03",
    )

    assert result["status"] == "success"
    assert result["series"][0]["official_status"] == "failed"
    assert result["series"][0]["date_results"][0]["official_status"] == "empty"
    assert result["source_selection"]["fallback_success"] == 1
    assert result["official_fanout"]["official_empty"] == 1
    assert result["official_fanout"]["fallback_attempts"] == 1
    assert storage.get_price_bars("CNF.AL.SHFE.main")[0]["source_profile"] == "akshare_futures"


@pytest.mark.asyncio
async def test_futures_market_data_sync_dry_run_reports_would_write_rows(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "preferred_order": ["exchange_official", "akshare_futures"],
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"], "timeout_seconds": 1},
        "akshare_futures": {"enabled": False},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    _seed_verified_calendar(storage)
    heartbeats = []
    original_heartbeat = storage.heartbeat_ingestion_run

    def recording_heartbeat(run_id, *, metadata=None):
        heartbeats.append(metadata or {})
        return original_heartbeat(run_id, metadata=metadata)

    async def fake_official_fetch(self, exchange, trade_date, *, mode="direct"):
        return [_official_contract_row(exchange=exchange, trade_date=trade_date)]

    monkeypatch.setattr(storage, "heartbeat_ingestion_run", recording_heartbeat)
    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.fetch_exchange_contract_bars",
        fake_official_fetch,
    )

    result = await FuturesMarketDataSyncService(storage, config).sync(
        series_ids=["CNF.CU.SHFE.main"],
        start_date="2024-06-03",
        end_date="2024-06-03",
        dry_run=True,
    )

    assert result["status"] == "partial"
    assert result["exchange_completeness"]["SHFE"]["remaining_missing_dates"] == [
        "2024-06-03"
    ]
    assert result["totals"]["inserted"] == 0
    assert result["totals"]["changed"] == 0
    assert result["totals"]["unchanged"] == 0
    assert result["totals"]["would_write_price_bars"] == 1
    write_result = result["series"][0]["write_result"]
    assert write_result["inserted"] == 0
    assert write_result["changed"] == 0
    assert write_result["unchanged"] == 0
    assert write_result["changelog_written"] == 0
    assert write_result["would_write_rows"] == 1
    assert write_result["new_business_date_rows"] == 0
    assert write_result["source_upgrade_rows"] == 0
    assert storage.get_price_bars("CNF.CU.SHFE.main") == []


@pytest.mark.asyncio
async def test_futures_market_data_sync_heartbeats_progress_metadata(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["market_data_sync"] = {
        "progress_log_every": 1,
        "heartbeat_every_seconds": 60,
    }
    config.modules["commodity_market_data"]["sources"] = {
        "preferred_order": ["exchange_official", "akshare_futures"],
        "exchange_official": {"enabled": True, "enabled_exchanges": ["SHFE"], "timeout_seconds": 1},
        "akshare_futures": {"enabled": False},
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    _seed_verified_calendar(storage)
    heartbeats = []
    original_heartbeat = storage.heartbeat_ingestion_run

    def recording_heartbeat(run_id, *, metadata=None):
        heartbeats.append(metadata or {})
        return original_heartbeat(run_id, metadata=metadata)

    async def fake_official_fetch(self, exchange, trade_date, *, mode="direct"):
        return [_official_contract_row(exchange=exchange, trade_date=trade_date)]

    monkeypatch.setattr(storage, "heartbeat_ingestion_run", recording_heartbeat)
    monkeypatch.setattr(
        "research.providers.official_futures.OfficialFuturesMarketDataProvider.fetch_exchange_contract_bars",
        fake_official_fetch,
    )

    result = await FuturesMarketDataSyncService(storage, config).sync(
        series_ids=["CNF.CU.SHFE.main"],
        start_date="2024-06-03",
        end_date="2024-06-03",
        dry_run=True,
    )

    with storage.get_connection() as conn:
        row = conn.execute(
            "SELECT metadata_json FROM ingestion_runs WHERE id = ?",
            (result["run_id"],),
        ).fetchone()
    metadata = json.loads(row["metadata_json"])

    assert result["status"] == "partial"
    assert any(item.get("progress", {}).get("stage") == "official_payload_fetch" for item in heartbeats)
    assert metadata["status"] == "partial"
    assert result["official_fanout"]["exchange_payload_requests"] == 1


@pytest.mark.asyncio
async def test_futures_market_data_sync_times_out_stuck_provider(monkeypatch, tmp_path):
    config = _research_config(tmp_path)
    config.modules["commodity_market_data"]["sources"] = {
        "akshare_futures": {"timeout_seconds": 1}
    }
    storage = FuturesStorageManager(config)
    storage.initialize()
    _seed_verified_calendar(storage)

    async def stuck_fetch_daily_bars(self, series, *, start_date=None, end_date=None, mode="direct"):
        await asyncio.sleep(5)
        return []

    monkeypatch.setattr(
        "research.providers.akshare_futures.AkshareFuturesMarketDataProvider.fetch_daily_bars",
        stuck_fetch_daily_bars,
    )

    result = await FuturesMarketDataSyncService(storage, config).sync(
        series_ids=["CNF.CU.SHFE.main"],
        start_date="2024-06-03",
        end_date="2024-06-03",
    )

    assert result["status"] == "partial"
    assert result["totals"]["failed"] == 1
    assert "CNF.CU.SHFE.main" in result["series"][0]["series_id"]
