"""Bounded, private SQLite fixtures for the reconciliation read path."""

import asyncio
import json
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

from research.financial_disclosure_incremental_sync import FinancialDisclosureIncrementalSyncService
from research.financial_statement_maintenance_repair import (
    FinancialMaintenanceRepairRouter,
    FinancialMaintenanceRepairTarget,
)
from research.storage import ResearchStorageManager
from utils.config_manager import ResearchConfig, ResearchStorageConfig


INSTRUMENT = "600001.SH"
PERIOD = "2026-06-30"
VERSION = "reconciliation_fixture.v1"


@pytest.fixture
def storage(tmp_path):
    config = ResearchConfig(storage=ResearchStorageConfig(
        db_path=str(tmp_path / "research.db"),
        financials_db_path=str(tmp_path / "financials.db"),
        valuation_db_path=str(tmp_path / "valuation.db"),
        interests_db_path=str(tmp_path / "interests.db"),
        attach_quotes_db=False,
    ))
    manager = ResearchStorageManager(config)
    manager.initialize()
    manager.financial_readiness_narrow_rows = True
    with closing(sqlite3.connect(manager.financials_db_path)) as writer, writer:
        writer.executemany(
            """INSERT INTO financial_source_field_mappings
               (mapping_version, profile, statement_family, canonical_fact, sina_field,
                ths_metric, relationship, source_unit, canonical_unit, value_type,
                approved_for_core, mapping_json, created_at, updated_at)
               VALUES (?, 'nonbank', 'income', ?, ?, '', 'exact', 'CNY', 'CNY', 'number', 1, '{}', 't', 't')""",
            [(VERSION, name, name) for name in ("revenue", "net_income_parent", "total_assets")],
        )
    return manager


def put_fact(writer, *, canonical="revenue", period=PERIOD, instrument=INSTRUMENT,
             name="published_revenue", source_file="official-1", source="cninfo",
             parser="fixture", raw='{}', updated="2026-09-01", value=42.0,
             history=False):
    table = "financial_numeric_facts_history" if history else "financial_numeric_facts_hot"
    writer.execute(
        f"""INSERT INTO {table} (
            source_file_id, instrument_id, symbol, exchange, report_period, fact_name,
            canonical_fact_name, canonical_version, fact_value, dimensions_json,
            source, source_mode, parser_version, raw_fact_json, created_at, updated_at
        ) VALUES (?, ?, '600001', 'SSE', ?, ?, ?, 'canonical.v1', ?, '{{"scope":"consolidated"}}',
                  ?, 'fixture', ?, ?, 't', ?)""",
        (source_file, instrument, period, name, canonical, value, source, parser, raw, updated),
    )


def readiness(storage, required=("revenue",), period=PERIOD):
    router = FinancialMaintenanceRepairRouter(storage=storage, research_config=storage.research_config)
    return router.readiness_for_target(
        FinancialMaintenanceRepairTarget(INSTRUMENT, "600001", "SSE", period, "nonbank"),
        required_core_facts=required, mapping_version=VERSION,
    )


def test_nested_pin_reuses_matching_db_without_leaking_on_exception(storage):
    class ProbeError(Exception):
        pass

    with pytest.raises(ProbeError), storage.financial_database_scope(), storage.pinned_financial_read_connection():
        with storage.get_connection() as first:
            assert first.execute("SELECT name FROM pragma_database_list WHERE name='main'").fetchone()[0] == "main"
        with storage.pinned_financial_read_connection(), storage.get_connection() as nested:
            assert nested is first
        with storage.valuation_database_scope(), storage.get_connection() as other:
            assert other is not first
            assert other.execute("SELECT file FROM pragma_database_list WHERE name='main'").fetchone()[0] == storage.valuation_db_path
        with storage.get_connection() as later:
            assert later is first
            assert later.execute("PRAGMA query_only").fetchone()[0] == 1
            assert not later.in_transaction
        raise ProbeError
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        first.execute("SELECT 1")


def test_reused_readiness_connection_sees_commit_from_another_connection(storage):
    with storage.reusable_read_connections():
        with storage.financial_database_scope(), storage.pinned_financial_read_connection(), storage.get_connection() as first:
            assert not readiness(storage)["ready"]
            with closing(sqlite3.connect(storage.financials_db_path)) as writer, writer:
                put_fact(writer)
            answer = readiness(storage)
            assert answer["ready"]
            assert answer["facts"]["revenue"]["fact_value"] == 42.0
            assert not first.in_transaction
        with storage.financial_database_scope(), storage.pinned_financial_read_connection(), storage.get_connection() as next_target:
            assert next_target is first
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        first.execute("SELECT 1")


def test_concurrent_worker_and_cancelled_scope_do_not_share_reader(storage):
    held = []

    async def separate_worker():
        with storage.reusable_read_connections(), storage.financial_database_scope(), storage.pinned_financial_read_connection(), storage.get_connection() as separate:
            assert separate is not held[0]

    async def worker():
        with storage.reusable_read_connections(), storage.financial_database_scope(), storage.pinned_financial_read_connection(), storage.get_connection() as reader:
            held.append(reader)
            await asyncio.create_task(separate_worker())
            asyncio.current_task().cancel()
            await asyncio.sleep(0)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(worker())
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        held[0].execute("SELECT 1")



def test_official_merge_decodes_only_missing_canonicals_with_full_wide_equivalence(storage, monkeypatch):
    local_raw = ('{"local_core_mapping":{"approved_for_core":true,"profiles":["nonbank"],'
                 f'"mapping_version":"{VERSION}"}}}}')
    with closing(sqlite3.connect(storage.financials_db_path)) as writer, writer:
        put_fact(writer, canonical="total_assets", name="assets", source_file="local",
                 source="sina", raw=local_raw)
        put_fact(writer, name="a_revenue", source_file="unofficial", source="sina", value=0,
                 updated="2026-10-03")
        put_fact(writer, name="a_revenue", source_file="hot-first", source="sse", value=17,
                 raw='{"source_profile":"cninfo_data20","raw_lineage":{"file":"hot-first"}}')
        put_fact(writer, name="a_revenue", source_file="hot-second", source="sse", value=18,
                 raw='{"parser_profile":"data20"}')
        put_fact(writer, name="a_revenue", source_file="history-tie", source="sse", value=19,
                 parser="data20", history=True)
        put_fact(writer, name="z_revenue", source_file="alphabetically-later", value=20,
                 updated="2026-11-03")
        put_fact(writer, canonical="net_income_parent", name="income", source_file="old-hot",
                 value=22, updated="2026-08-01")
        put_fact(writer, canonical="net_income_parent", name="income", source_file="new-history",
                 source="fallback", parser="cninfo.v2", value=23, history=True)
        for i in range(50):
            put_fact(writer, canonical=f"unrelated_{i}", name=f"unrelated_{i}")
        put_fact(writer, period="2026-03-31", name="a_revenue", source_file="other-period")
        put_fact(writer, instrument="600002.SH", name="a_revenue", source_file="other-instrument")

    repo = storage.financial_statements
    wide = SimpleNamespace(get_local_core_facts=repo.get_local_core_facts,
                           get_numeric_facts=repo.get_numeric_facts)
    required = ("total_assets", "revenue", "net_income_parent")
    with monkeypatch.context() as patch:
        patch.setattr(storage, "financial_statements", wide)
        expected = readiness(storage, required)
    assert expected["ready"]
    assert expected["facts"]["revenue"]["source_file_id"] == "hot-first"
    assert expected["facts"]["net_income_parent"]["source_file_id"] == "new-history"
    assert expected["facts"]["revenue"]["raw_fact"]["raw_lineage"] == {"file": "hot-first"}
    assert expected["facts"]["revenue"]["dimensions"] == {"scope": "consolidated"}
    full_decode = ResearchStorageManager._decode_financial_numeric_fact_row
    official_candidates = []

    def observe_decode(row):
        official_candidates.append((row["instrument_id"], row["report_period"], row["canonical_fact_name"]))
        return full_decode(row)

    def unexpected_probe(*args, **kwargs):
        pytest.fail("a matching official fact or no missing canonicals needs no compatibility probe")

    monkeypatch.setattr(repo, "has_official_merge_source", unexpected_probe)
    monkeypatch.setattr(storage, "_decode_financial_numeric_fact_row", observe_decode)
    assert readiness(storage, required) == expected
    assert len(official_candidates) == 7
    assert set(official_candidates) == {
        (INSTRUMENT, PERIOD, "revenue"), (INSTRUMENT, PERIOD, "net_income_parent"),
    }
    official_candidates.clear()
    assert readiness(storage, ("total_assets",))["ready"]
    assert official_candidates == []



@pytest.mark.parametrize(
    ("unrelated_source", "has_legacy_fact", "expected_ready"),
    [
        pytest.param("official", True, True, id="unrelated-official-in-history"),
        pytest.param("absent", True, False, id="no-unrelated-fact"),
        pytest.param("nonofficial", True, False, id="keyword-in-unrecognized-raw-key"),
        pytest.param("official", False, False, id="no-fact-missing-overlap"),
    ],
)
def test_legacy_mapping_readiness_matches_serialized_wide_answer(
    storage, monkeypatch, unrelated_source, has_legacy_fact, expected_ready,
):
    retired = "retired_fixture_canonical"
    with closing(sqlite3.connect(storage.financials_db_path)) as writer, writer:
        if has_legacy_fact:
            put_fact(writer, canonical=retired, name="retired_fact", source_file="legacy",
                     source="sina", raw=json.dumps({"local_core_mapping": {
                         "approved_for_core": True, "mapping_version": VERSION,
                         "profiles": ["nonbank"],
                     }}))
        # These official rows must not open the merge gate for this target.
        put_fact(writer, canonical="unrelated", period="2026-03-31")
        put_fact(writer, canonical="unrelated", instrument="600002.SH", source_file="other-instrument")
        put_fact(writer, canonical="", source_file="blank-canonical")
        if unrelated_source == "official":
            # JSON escapes a marker character; the legacy predicate sees the decoded raw field.
            put_fact(writer, canonical="unrelated", source_file="official-history", source="sse",
                     raw=r'{"parser_profile":"\u0044ATA20"}', history=True)
        elif unrelated_source == "nonofficial":
            put_fact(writer, canonical="unrelated", source_file="nonofficial", source="sse",
                     raw='{"raw_lineage":"cninfo_data20"}')

    repo = storage.financial_statements
    wide = SimpleNamespace(get_local_core_facts=repo.get_local_core_facts,
                           get_numeric_facts=repo.get_numeric_facts)
    with monkeypatch.context() as patch:
        patch.setattr(storage, "financial_statements", wide)
        expected = readiness(storage, (retired,))
    assert expected["ready"] is expected_ready
    assert [item["canonical_fact"] for item in expected["missing_fields"]] == (
        [] if expected_ready else [retired]
    )
    assert set(expected["facts"]) == ({retired} if has_legacy_fact else set())

    full_decode = storage._decode_financial_numeric_fact_row
    full_rows = []

    def observe_decode(row):
        full_rows.append(row["canonical_fact_name"])
        return full_decode(row)

    original_probe = repo.has_official_merge_source
    probed = []

    def observe_probe(instrument_id, *, report_period, checked_canonical_facts, is_official):
        probed.append((instrument_id, report_period, checked_canonical_facts))
        return original_probe(
            instrument_id, report_period=report_period,
            checked_canonical_facts=checked_canonical_facts, is_official=is_official,
        )

    monkeypatch.setattr(repo, "has_official_merge_source", observe_probe)
    monkeypatch.setattr(storage, "_decode_financial_numeric_fact_row", observe_decode)
    actual = readiness(storage, (retired,))
    assert json.dumps(actual) == json.dumps(expected)
    assert probed == ([(INSTRUMENT, PERIOD, [retired])] if has_legacy_fact else [])
    # Only the narrowly requested candidate can run through the full lineage decoder.
    assert full_rows == ([retired] if has_legacy_fact else [])



def service_for(storage):
    return FinancialDisclosureIncrementalSyncService(
        storage=storage, research_config=storage.research_config,
        db_ops=object(), announcement_service=object(),
    )


def test_scan_reuses_metadata_but_invalidates_on_external_commit(storage, monkeypatch):
    service = service_for(storage)
    instrument = {"instrument_id": INSTRUMENT, "listed_date": "2026-12-01"}
    periods = ["2025-09-30", "2025-12-31", "2026-03-31", PERIOD]
    profiles = []
    metadata = []
    financial_connections = []
    company = storage.get_company_profile
    industry = storage.get_industry_membership
    local_core = storage.financial_statements.get_local_core_facts
    real_readiness = service._readiness_for_candidate

    def observe_company(*args, **kwargs):
        metadata.append("company")
        return company(*args, **kwargs)

    def observe_industry(*args, **kwargs):
        metadata.append("industry")
        return industry(*args, **kwargs)

    def observe_core(*args, **kwargs):
        with storage.get_connection() as conn:
            financial_connections.append(conn)
        return local_core(*args, **kwargs)

    def observe_readiness(candidate, **kwargs):
        profiles.append(candidate.profile)
        answer = real_readiness(candidate, **kwargs)
        if len(profiles) == 2:
            with closing(sqlite3.connect(storage.db_path)) as writer, writer:
                writer.execute(
                    """INSERT INTO company_profiles
                       (instrument_id, symbol, company_name, short_name, exchange, industry_raw,
                        source, source_mode, data_as_of, profile_json, created_at, updated_at)
                       VALUES (?, '600001', '示例银行', '示例银行', 'SSE', '银行',
                               'fixture', 'fixture', 't', '{}', 't', 't')""",
                    (INSTRUMENT,),
                )
        return answer

    monkeypatch.setattr(storage, "get_company_profile", observe_company)
    monkeypatch.setattr(storage, "get_industry_membership", observe_industry)
    monkeypatch.setattr(storage.financial_statements, "get_local_core_facts", observe_core)
    monkeypatch.setattr(service, "_readiness_for_candidate", observe_readiness)
    found = asyncio.run(service._build_candidates(
        instruments=[instrument], events=[], report_periods=periods,
        required_core_facts=["revenue"], mapping_version=VERSION, max_candidates=0,
        run_id=None, dry_run=True,
    ))
    assert list(found) == [(INSTRUMENT, period) for period in periods]
    assert profiles == ["nonbank", "nonbank", "bank", "bank"]
    assert all(candidate.classification == "pre_listing_period" for candidate in found.values())
    assert all(candidate.reasons == ["lifecycle:pre_listing_period"] for candidate in found.values())
    assert metadata == ["industry", "company"] * 2
    assert len(set(financial_connections)) == 1
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        financial_connections[0].execute("SELECT 1")


def test_cleanup_reuses_readers_and_keeps_only_original_deletion_set(storage, monkeypatch):
    service = service_for(storage)
    instrument = {"instrument_id": INSTRUMENT, "listed_date": "2026-12-01"}
    ready_periods = ["2026-03-31", PERIOD]
    missing_period = "2026-09-30"
    with closing(sqlite3.connect(storage.financials_db_path)) as writer, writer:
        for period in ready_periods:
            put_fact(writer, period=period, source_file=period)
        records = [
            (period, f"local-gap:{INSTRUMENT}:{period}", "blocking_gap", "pre_listing_period", '["lifecycle:pre_listing_period"]')
            for period in [*ready_periods, missing_period]
        ] + [(PERIOD, "accepted-delay", "accepted_disclosure_gap", "disclosure_gap", '["periodic_report_delayed"]')]
        writer.executemany(
            """INSERT INTO financial_disclosure_event_state
               (instrument_id, report_period, announcement_id, status, classification,
                selection_reasons_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, 't', 't')""",
            [(INSTRUMENT, *record) for record in records],
        )
    connections = []
    company_reads = []
    official_rows = []
    local_core = storage.financial_statements.get_local_core_facts
    company = storage.get_company_profile
    full_decode = ResearchStorageManager._decode_financial_numeric_fact_row

    def observe_core(*args, **kwargs):
        with storage.get_connection() as conn:
            connections.append(conn)
        return local_core(*args, **kwargs)

    def observe_company(*args, **kwargs):
        company_reads.append(args[0])
        return company(*args, **kwargs)

    def observe_decode(row):
        official_rows.append(row["canonical_fact_name"])
        return full_decode(row)

    with closing(sqlite3.connect(storage.financials_db_path)) as writer, writer:
        put_fact(writer, canonical="unrelated", name="other", source_file="unrelated", period=PERIOD)
    monkeypatch.setattr(storage.financial_statements, "get_local_core_facts", observe_core)
    monkeypatch.setattr(storage, "get_company_profile", observe_company)
    monkeypatch.setattr(storage, "_decode_financial_numeric_fact_row", observe_decode)
    assert asyncio.run(service._clear_stale_ready_local_gap_states(
        instruments=[instrument], required_core_facts=["revenue"],
        mapping_version=VERSION, dry_run=False,
    )) == 2
    with closing(sqlite3.connect(storage.financials_db_path)) as reader:
        assert set(reader.execute(
            """SELECT report_period, announcement_id, status, classification, selection_reasons_json
               FROM financial_disclosure_event_state"""
        )) == set(records[-2:])
    assert official_rows == ["revenue", "revenue"]
    assert company_reads == [INSTRUMENT]
    assert len(connections) == 3
    assert len(set(connections)) == 1



def test_mapping_policy_uses_the_new_route_after_another_database_was_read(storage, monkeypatch):
    with closing(sqlite3.connect(storage.valuation_db_path)) as writer, writer:
        writer.execute(
            """INSERT INTO financial_source_field_mappings
               (mapping_version, profile, statement_family, canonical_fact, sina_field,
                ths_metric, relationship, source_unit, canonical_unit, value_type,
                approved_for_core, mapping_json, created_at, updated_at)
               VALUES (?, 'nonbank', 'income', 'equity_parent', 'equity', '', 'exact',
                       'CNY', 'CNY', 'number', 1, '{}', 't', 't')""",
            (VERSION,),
        )
    with storage.reusable_read_connections():
        assert readiness(storage)["approved_canonical_facts"] == [
            "net_income_parent", "revenue", "total_assets",
        ]
        monkeypatch.setattr(storage, "financials_db_path", storage.valuation_db_path)
        answer = readiness(storage, ("equity_parent",))
        assert answer["approved_canonical_facts"] == ["equity_parent"]
        assert answer["missing_fields"][0]["reason"] == "missing_local_core_fact"
