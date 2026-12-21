import asyncio
import sqlite3
from pathlib import Path

import pytest
from contextlib import closing

from research.financial_pit_panel import FinancialPitPanelStore
from test_financial_pit_panel import FINANCIALS_DDL, _insert_fact, _make_dbs


PERIOD = "2025-12-31"
PAIR = ("600001.SH", PERIOD)


def test_next_owner_replays_committed_disclosure_after_writer_is_gone(tmp_path):
    from research.financial_pit_dirty import DisclosurePitDirty

    financials, quotes, valuation = _make_dbs(tmp_path)
    store = FinancialPitPanelStore(financials, quotes, valuation)
    store.initialize()
    with closing(store.connect()) as conn, conn:
        _insert_fact(conn, *PAIR)
    store.refresh_pairs([PAIR])
    with closing(store.connect()) as conn:
        assert conn.execute("SELECT available_at FROM financial_pit_panel").fetchone()[0] == "2026-04-30"

    with DisclosurePitDirty(financials).disclosure_write(PAIR):
        with closing(store.connect()) as conn, conn:
            conn.execute(
                "INSERT INTO financial_disclosure_event_state VALUES (?, ?, ?, ?, ?)",
                (*PAIR, "2026-03-02", "periodic_report", "[]"),
            )

    # A new owner has no in-memory knowledge of the preceding write.
    owner = FinancialPitPanelStore(financials, quotes, valuation)
    dirty = DisclosurePitDirty(financials)
    assert list(dirty.pending(25)) == [PAIR]
    asyncio.run(owner.refresh_disclosure_batch(dirty, dirty.pending(25)))
    assert dirty.pending(25) == {}
    with closing(store.connect()) as conn:
        assert conn.execute("SELECT available_at FROM financial_pit_panel").fetchone()[0] == "2026-03-02"


@pytest.mark.parametrize(("backlog_size", "contention"), [
    (1, None), (28, None), (28, "snapshot"), (28, "page"), (28, "page-cancel"),
])
def test_normal_empty_disclosure_sync_recovers_but_dry_run_leaves_queue(
    tmp_path, monkeypatch, backlog_size, contention,
):
    from research.financial_disclosure_incremental_sync import FinancialDisclosureIncrementalSyncService
    from research.financial_pit_dirty import DisclosurePitDirty
    from test_financial_disclosure_incremental_sync import (
        _FakeAnnouncementService, _FakeDbOps, _FakeStorage, _research_config,
    )

    financials, quotes, valuation = _make_dbs(tmp_path)
    config = _research_config(tmp_path)
    config.storage.quotes_db_path = str(quotes)
    config.storage.valuation_db_path = str(valuation)
    storage = _FakeStorage()
    storage.financials_db_path = str(financials)
    service = FinancialDisclosureIncrementalSyncService(
        db_ops=_FakeDbOps(), storage=storage, research_config=config,
        announcement_service=_FakeAnnouncementService([]),
    )

    async def no_instruments(*args, **kwargs):
        return []

    monkeypatch.setattr(service, "_load_active_instruments", no_instruments)
    store = FinancialPitPanelStore(financials, quotes, valuation)
    store.initialize()
    dirty = DisclosurePitDirty(financials)
    with dirty.disclosure_write(PAIR):
        with closing(store.connect()) as conn, conn:
            _insert_fact(conn, *PAIR)
    later = ("600998.SH", PERIOD)
    if backlog_size > 1:
        backlog = [(f"{600002 + i}.SH", PERIOD) for i in range(backlog_size - 1)]
        store.refresh_pairs([PAIR])
        # Seed old panel rows with no facts and a real persistent DELETE failure
        # in the first page. Later pages must still delete their obsolete rows.
        with closing(store.connect()) as conn, conn:
            saved = dict(conn.execute("SELECT * FROM financial_pit_panel").fetchone())
            conn.execute("DELETE FROM financial_pit_panel")
            for instrument, _ in (backlog[0], backlog[-1], later):
                conn.execute(f"INSERT INTO financial_pit_panel VALUES ({','.join('?' for _ in saved)})", tuple(
                    dict(saved, instrument_id=instrument).values()
                ))
            conn.execute("""CREATE TRIGGER never_delete_first BEFORE DELETE ON financial_pit_panel
                WHEN OLD.instrument_id='600002.SH'
                BEGIN SELECT RAISE(ABORT, 'persistent fixture PIT failure'); END""")
        with closing(sqlite3.connect(dirty.path)) as conn, conn:
            conn.executemany("INSERT INTO dirty(instrument, period) VALUES (?, ?)", backlog)
        write = store._write_pair

        def write_and_enqueue(conn, pair, row):
            write(conn, pair, row)
            if pair == PAIR:
                def enqueue_after_start():
                    with dirty.disclosure_write(later):
                        pass
                asyncio.get_running_loop().call_soon(enqueue_after_start)

        monkeypatch.setattr(FinancialPitPanelStore, "_write_pair", staticmethod(write_and_enqueue))
    before = dirty.path.read_bytes()
    dry = asyncio.run(service.sync(exchanges=["SSE"], dry_run=True))
    assert dry["candidate_count"] == 0
    assert dirty.path.read_bytes() == before
    with closing(store.connect()) as conn:
        assert conn.execute("SELECT count(*) FROM financial_pit_panel").fetchone()[0] == (3 if backlog_size > 1 else 0)
    async def run_sync():
        held = asyncio.Event()
        release = asyncio.Event()
        publisher = None

        async def hold_real_lock():
            with dirty._locked(wait=0):
                held.set()
                await release.wait()

        page_one = asyncio.Event()
        recover_batch = service._run_disclosure_pit

        async def interleave(run, batch):
            nonlocal publisher
            await recover_batch(run, batch)
            if not page_one.is_set():
                assert len(batch) == 25
                publisher = asyncio.create_task(hold_real_lock())
                await held.wait()
                page_one.set()

        if contention == "snapshot":
            publisher = asyncio.create_task(hold_real_lock())
            await held.wait()
        elif contention:
            monkeypatch.setattr(service, "_run_disclosure_pit", interleave)
        task = asyncio.create_task(service.sync(exchanges=["SSE"]))
        try:
            if contention:
                await asyncio.wait_for(held.wait(), 60)
                await asyncio.sleep(0.35)
                assert not task.done(), "startup recovery abandoned the backlog on publisher contention"
                if contention == "page-cancel":
                    task.cancel("stop while waiting for startup page two")
                    with pytest.raises(asyncio.CancelledError, match="startup page two"):
                        await asyncio.wait_for(task, 1)
                    return None
                release.set()
            return await asyncio.wait_for(task, 120)
        finally:
            release.set()
            if publisher:
                await publisher

    result = asyncio.run(run_sync())
    if contention == "page-cancel":
        assert set(dirty.pending(100)) == {backlog[0], *backlog[-3:], later}
        with closing(store.connect()) as conn:
            assert conn.execute("SELECT count(*) FROM financial_pit_panel WHERE instrument_id=?", (backlog[-1][0],)).fetchone()[0] == 1
        return
    assert result["candidate_count"] == 0
    with closing(store.connect()) as conn:
        visible = {tuple(row) for row in conn.execute("SELECT instrument_id, report_period FROM financial_pit_panel")}
    if backlog_size > 1:
        assert set(dirty.pending(100)) == {backlog[0], later}
        assert visible == {PAIR, backlog[0], later}
        with closing(sqlite3.connect(dirty.path)) as conn:
            assert conn.execute("SELECT seq FROM sqlite_sequence WHERE name='dirty'").fetchone()[0] == backlog_size + 2
    else:
        assert dirty.pending(25) == {}
        assert visible == {PAIR}


def test_ordinary_refresh_cannot_overwrite_newer_disclosure_batch(tmp_path, monkeypatch):
    from research.financial_pit_dirty import DisclosurePitDirty

    financials, _, _ = _make_dbs(tmp_path)
    ordinary = FinancialPitPanelStore(financials)
    recovery = FinancialPitPanelStore(financials)
    dirty = DisclosurePitDirty(financials)
    ordinary.initialize()
    with closing(ordinary.connect()) as conn, conn:
        _insert_fact(conn, *PAIR)
    prepare = ordinary._prepare_pair
    injected = False

    def concurrent_after_prepare(*args):
        nonlocal injected
        row = prepare(*args)
        if not injected:
            injected = True
            with dirty.disclosure_write(PAIR):
                with closing(recovery.connect()) as conn, conn:
                    conn.execute(
                        "INSERT INTO financial_disclosure_event_state VALUES (?, ?, ?, ?, ?)",
                        (*PAIR, "2026-03-02", "periodic_report", "[]"),
                    )
            asyncio.run(recovery.refresh_disclosure_batch(dirty, dirty.pending(25)))
            assert dirty.pending(25) == {}
        return row

    monkeypatch.setattr(ordinary, "_prepare_pair", concurrent_after_prepare)
    ordinary.refresh_pairs([PAIR])
    with closing(ordinary.connect()) as conn:
        assert conn.execute("SELECT available_at FROM financial_pit_panel").fetchone()[0] == "2026-03-02"


def test_failed_pair_keeps_committed_neighbors_and_replays_only_unfinished(tmp_path):
    from research.financial_pit_dirty import DisclosurePitDirty

    financials, _, _ = _make_dbs(tmp_path)
    store = FinancialPitPanelStore(financials)
    store.initialize()
    dirty = DisclosurePitDirty(financials)
    failed = ("600002.SH", PERIOD)
    last = ("600003.SH", PERIOD)
    for pair in (PAIR, failed, last):
        with dirty.disclosure_write(pair):
            with closing(store.connect()) as conn, conn:
                _insert_fact(conn, *pair)
    with closing(store.connect()) as conn, conn:
        conn.execute("""CREATE TRIGGER fail_one BEFORE INSERT ON financial_pit_panel
            WHEN NEW.instrument_id = '600002.SH'
            BEGIN SELECT RAISE(ABORT, 'injected PIT failure'); END""")
    asyncio.run(store.refresh_disclosure_batch(dirty, dirty.pending(25)))
    assert list(dirty.pending(25)) == [failed]
    with closing(store.connect()) as conn, conn:
        initial = conn.execute("SELECT * FROM financial_pit_panel ORDER BY instrument_id").fetchall()
        assert [row["instrument_id"] for row in initial] == [PAIR[0], last[0]]
        conn.execute("DROP TRIGGER fail_one")
    new_owner = FinancialPitPanelStore(financials)
    asyncio.run(new_owner.refresh_disclosure_batch(dirty, dirty.pending(25)))
    assert dirty.pending(25) == {}
    with closing(store.connect()) as conn:
        recovered = conn.execute("SELECT * FROM financial_pit_panel ORDER BY instrument_id").fetchall()
        assert [row["instrument_id"] for row in recovered] == [PAIR[0], failed[0], last[0]]
        assert [recovered[0], recovered[2]] == initial


def test_cancellation_does_not_flush_remaining_pairs(tmp_path, monkeypatch):
    import pytest
    from research.financial_pit_dirty import DisclosurePitDirty

    financials, _, _ = _make_dbs(tmp_path)
    store = FinancialPitPanelStore(financials)
    store.initialize()
    dirty = DisclosurePitDirty(financials)
    remaining = ("600002.SH", PERIOD)
    for pair in (PAIR, remaining):
        with dirty.disclosure_write(pair):
            with closing(store.connect()) as conn, conn:
                _insert_fact(conn, *pair)
    original = store._write_pair

    def request_cancel(conn, pair, row):
        original(conn, pair, row)
        asyncio.get_running_loop().call_soon(asyncio.current_task().cancel, "stop PIT batch")

    monkeypatch.setattr(store, "_write_pair", request_cancel)
    with pytest.raises(asyncio.CancelledError, match="stop PIT batch"):
        asyncio.run(store.refresh_disclosure_batch(dirty, dirty.pending(25)))
    assert list(dirty.pending(25)) == [remaining]
    with closing(store.connect()) as conn:
        assert [row[0] for row in conn.execute("SELECT instrument_id FROM financial_pit_panel")] == [PAIR[0]]


def test_full_rebuild_cannot_overwrite_a_newer_disclosure_refresh(tmp_path, monkeypatch):
    import pytest
    from research.financial_pit_dirty import DisclosurePitDirty

    financials, _, _ = _make_dbs(tmp_path)
    full = FinancialPitPanelStore(financials)
    live = FinancialPitPanelStore(financials)
    full.initialize()
    with closing(full.connect()) as conn, conn:
        _insert_fact(conn, *PAIR)
    derive = full._derive_all_rows
    dirty = DisclosurePitDirty(financials)

    def concurrent(*args):
        rows = derive(*args)
        with dirty.disclosure_write(PAIR):
            with closing(live.connect()) as conn, conn:
                conn.execute(
                    "INSERT INTO financial_disclosure_event_state VALUES (?, ?, ?, ?, ?)",
                    (*PAIR, "2026-03-02", "periodic_report", "[]"),
                )
        asyncio.run(live.refresh_disclosure_batch(dirty, dirty.pending(25)))
        return rows

    monkeypatch.setattr(full, "_derive_all_rows", concurrent)
    with pytest.raises(RuntimeError, match="changed during full PIT build"):
        full.build_full()
    assert dirty.pending(25) == {}
    with closing(live.connect()) as conn:
        assert conn.execute("SELECT available_at FROM financial_pit_panel").fetchone()[0] == "2026-03-02"


@pytest.mark.parametrize("window,expected", [
    ("before_state", "2026-04-30"),
    ("after_state", "2026-03-02"),
    ("after_panel", "2026-03-02"),
])
def test_process_exit_leaves_recoverable_intent(tmp_path, window, expected):
    import os
    import subprocess
    import sys
    from research.financial_pit_dirty import DisclosurePitDirty

    financials, _, _ = _make_dbs(tmp_path)
    store = FinancialPitPanelStore(financials)
    store.initialize()
    with closing(store.connect()) as conn, conn:
        _insert_fact(conn, *PAIR)
    store.refresh_pairs([PAIR])
    script = '''
import os, sqlite3, sys
from contextlib import closing
from research.financial_pit_dirty import DisclosurePitDirty
from research.financial_pit_panel import FinancialPitPanelStore

path, window, instrument, period = sys.argv[1:]
pair = instrument, period
dirty = DisclosurePitDirty(path)
with dirty.disclosure_write(pair) as generation:
    if window == "before_state":
        os._exit(71)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("INSERT INTO financial_disclosure_event_state VALUES (?, ?, ?, ?, ?)",
                     (*pair, "2026-03-02", "periodic_report", "[]"))
    if window == "after_state":
        os._exit(71)
with dirty.publish(pair, generation) as current:
    assert current
    FinancialPitPanelStore(path).refresh_pairs([pair])
    os._exit(71)
'''
    proc = subprocess.run(
        [sys.executable, "-c", script, str(financials), window, *PAIR],
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[3])}, timeout=60, check=False,
    )
    assert proc.returncode == 71
    dirty = DisclosurePitDirty(financials)
    assert list(dirty.pending(25)) == [PAIR]
    with closing(store.connect()) as conn:
        before = conn.execute("SELECT available_at FROM financial_pit_panel").fetchone()[0]
        assert before == (expected if window == "after_panel" else "2026-04-30")
    asyncio.run(store.refresh_disclosure_batch(dirty, dirty.pending(25)))
    assert dirty.pending(25) == {}
    with closing(store.connect()) as conn:
        assert conn.execute("SELECT available_at FROM financial_pit_panel").fetchone()[0] == expected


def test_stale_batch_cannot_ack_new_intent_or_overwrite_concurrent_publication(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from research.financial_pit_dirty import DisclosurePitDirty

    financials, _, _ = _make_dbs(tmp_path)
    old = FinancialPitPanelStore(financials)
    new = FinancialPitPanelStore(financials)
    dirty = DisclosurePitDirty(financials)
    old.initialize()
    with dirty.disclosure_write(PAIR):
        with closing(old.connect()) as conn, conn:
            _insert_fact(conn, *PAIR)
    old.refresh_pairs([PAIR])
    old_batch = dirty.pending(25)
    prepared, resume = Event(), Event()
    original = old._prepare_pair

    def pause(*args):
        row = original(*args)
        prepared.set()
        assert resume.wait(10)
        return row

    monkeypatch.setattr(old, "_prepare_pair", pause)
    with ThreadPoolExecutor(1) as executor:
        future = executor.submit(lambda: asyncio.run(old.refresh_disclosure_batch(dirty, old_batch)))
        try:
            assert prepared.wait(10)
            with dirty.disclosure_write(PAIR):
                # A read connection must not see a new panel while only intent exists.
                with closing(new.connect()) as conn:
                    assert conn.execute("SELECT available_at FROM financial_pit_panel").fetchone()[0] == "2026-04-30"
                # A racing process/thread cannot even snapshot the new intent
                # before the corresponding writer commits/releases the fence.
                with ThreadPoolExecutor(1) as reader:
                    with pytest.raises(TimeoutError, match="PIT recovery lock busy"):
                        reader.submit(dirty.pending, 25).result(timeout=5)
                with closing(new.connect()) as conn, conn:
                    conn.execute(
                        "INSERT INTO financial_disclosure_event_state VALUES (?, ?, ?, ?, ?)",
                        (*PAIR, "2026-03-02", "periodic_report", "[]"),
                    )
            new_batch = dirty.pending(25)
            assert new_batch[PAIR] != old_batch[PAIR]
            # A stale claimant cannot delete the newer, still-pending intent.
            with dirty.publish(PAIR, old_batch[PAIR]) as current:
                assert not current
            assert dirty.pending(25) == new_batch
            asyncio.run(new.refresh_disclosure_batch(dirty, new_batch))
            assert dirty.pending(25) == {}
        finally:
            resume.set()
        future.result(timeout=10)
    with closing(new.connect()) as conn:
        assert conn.execute("SELECT available_at FROM financial_pit_panel").fetchone()[0] == "2026-03-02"


@pytest.mark.parametrize("failure", ["pit", "cancel", "intent", "busy", "busy-cancel"])
def test_disclosure_sync_commits_state_before_pit_and_keeps_recovery(tmp_path, monkeypatch, failure):
    from research.financial_disclosure_events import FinancialDisclosureEvent
    from research.financial_disclosure_incremental_sync import (
        FinancialDisclosureIncrementalSyncService, FinancialDisclosureMaintenanceCandidate,
    )
    from research.financial_pit_dirty import DisclosurePitDirty
    from research.storage import ResearchStorageManager
    from test_financial_disclosure_incremental_sync import (
        _FakeAnnouncementService, _FakeDbOps, _research_config,
    )

    config = _research_config(tmp_path)
    # Optional inputs not needed here; don't point the fenced queue at absent
    # configured files or at another test's relative database.
    config.storage.quotes_db_path = ""
    config.storage.valuation_db_path = ""
    storage = ResearchStorageManager(config)
    store = FinancialPitPanelStore(storage.financials_db_path)
    # Reuse production SQL for the two state tables; the other tables are
    # lightweight PIT fixtures, so initializing unrelated domains is unnecessary.
    with closing(sqlite3.connect(":memory:")) as schema, closing(store.connect()) as conn:
        storage._create_tables(schema)
        start = FINANCIALS_DDL.index("CREATE TABLE financial_disclosure_event_state")
        end = FINANCIALS_DDL.index("CREATE TABLE financial_numeric_facts_hot", start)
        conn.executescript(FINANCIALS_DDL[:start] + FINANCIALS_DDL[end:])
        for table in ("ingestion_runs", "financial_disclosure_event_state"):
            conn.execute(schema.execute("SELECT sql FROM sqlite_master WHERE name=?", (table,)).fetchone()[0])
    store.initialize()
    dirty = DisclosurePitDirty(storage.financials_db_path)
    with closing(store.connect()) as conn, conn:
        _insert_fact(conn, *PAIR)
        if failure == "pit":
            conn.execute("""CREATE TRIGGER fail_panel BEFORE INSERT ON financial_pit_panel
                    BEGIN SELECT RAISE(ABORT, 'injected PIT failure'); END""")
    service = FinancialDisclosureIncrementalSyncService(
        db_ops=_FakeDbOps(), storage=storage, research_config=config,
        announcement_service=_FakeAnnouncementService([]),
    )
    candidate = FinancialDisclosureMaintenanceCandidate(
        instrument_id=PAIR[0], report_period=PAIR[1], symbol="600001", exchange="SSE",
        profile="general", reasons=["test_reason"], events=[FinancialDisclosureEvent(
            instrument_id=PAIR[0], report_period=PAIR[1], classification="formal_report",
            reasons=["test_reason"], announcement_id="fixture-formal", announcement_time="2026-03-02",
            title="Annual report",
        )],
    )

    async def candidates(**kwargs):
        return {candidate.key: candidate}

    monkeypatch.setattr(service, "_build_candidates", candidates)
    monkeypatch.setattr(service, "_readiness_for_candidate", lambda *a, **k: {"ready": True, "missing_fields": []})
    if failure == "cancel":
        monkeypatch.setenv("QUOTE_ENABLE_DISCLOSURE_PIT_BATCH", "1")

        async def cancelled(**kwargs):
            raise asyncio.CancelledError("stop before flush")
        monkeypatch.setattr(service, "_clear_stale_ready_local_gap_states", cancelled)
        with pytest.raises(asyncio.CancelledError, match="stop before flush"):
            asyncio.run(service.sync(exchanges=["SSE"], reconciliation=True))
    elif failure == "intent":
        # An unusable sidecar must not let the business write escape untracked.
        dirty.path.write_text("not a database")
        with pytest.raises(sqlite3.DatabaseError, match="file is not a database"):
            asyncio.run(service.sync(exchanges=["SSE"], reconciliation=True))
    elif failure in ("busy", "busy-cancel"):
        async def contend():
            at_apply = asyncio.Event()
            enter_apply = asyncio.Event()

            async def wait_for_publisher(**kwargs):
                at_apply.set()
                await enter_apply.wait()
                return await candidates(**kwargs)

            monkeypatch.setattr(service, "_build_candidates", wait_for_publisher)
            sync_task = asyncio.create_task(service.sync(exchanges=["SSE"], reconciliation=True))
            await asyncio.wait_for(at_apply.wait(), 5)
            other = ("600099.SH", PERIOD)
            with dirty.disclosure_write(other) as generation:
                pass
            # Hold the real publisher lock beyond the old 250 ms timeout.
            with dirty.publish(other, generation) as current:
                assert current
                enter_apply.set()
                await asyncio.sleep(0.35)
                if sync_task.done():
                    sync_task.result()  # Surface the premature state-write failure.
                    pytest.fail("disclosure sync completed while the publisher held the lock")
                with storage.financial_database_scope():
                    assert storage.list_financial_disclosure_event_states() == []
                if failure == "busy-cancel":
                    sync_task.cancel("cancel during publisher contention")
                    with pytest.raises(asyncio.CancelledError, match="cancel during publisher contention"):
                        await asyncio.wait_for(sync_task, 1)
            if failure == "busy":
                assert (await asyncio.wait_for(sync_task, 5))["status"] == "success"

        asyncio.run(contend())
    else:
        result = asyncio.run(service.sync(exchanges=["SSE"], reconciliation=True))
        assert result["status"] == "success"
        assert result["unchanged_count"] == 1
    with storage.financial_database_scope():
        states = storage.list_financial_disclosure_event_states()
    if failure in ("intent", "busy-cancel"):
        assert states == []
        if failure == "busy-cancel":
            assert dirty.pending(25) == {}
    else:
        assert [(s["announcement_id"], s["status"], s["classification"], s["selection_reasons"], s["missing_fields"])
                for s in states] == [("fixture-formal", "unchanged", "periodic_report_available", ["test_reason"], [])]
        assert list(dirty.pending(25)) == ([] if failure == "busy" else [PAIR])
    with closing(store.connect()) as conn:
        assert conn.execute("SELECT count(*) FROM financial_pit_panel").fetchone()[0] == (failure == "busy")


@pytest.mark.parametrize("batch_enabled", [False, True])
def test_scoped_batch_matches_every_column_and_loads_shared_inputs_once(tmp_path, monkeypatch, batch_enabled):
    from research import financial_pit_panel
    from research.financial_disclosure_incremental_sync import FinancialDisclosureIncrementalSyncService
    from research.financial_pit_dirty import DisclosurePitDirty
    from test_financial_disclosure_incremental_sync import (
        _FakeAnnouncementService, _FakeDbOps, _FakeStorage, _research_config,
    )
    from datetime import datetime
    from time import perf_counter

    if batch_enabled:
        monkeypatch.setenv("QUOTE_ENABLE_DISCLOSURE_PIT_BATCH", "1")
    else:
        monkeypatch.delenv("QUOTE_ENABLE_DISCLOSURE_PIT_BATCH", raising=False)

    monkeypatch.setattr(financial_pit_panel, "get_shanghai_time", lambda: datetime(2026, 5, 1))
    root_a, root_b = tmp_path / "legacy", tmp_path / "batch"
    root_a.mkdir()
    root_b.mkdir()
    reference = FinancialPitPanelStore(*_make_dbs(root_a))
    target = FinancialPitPanelStore(*_make_dbs(root_b))
    absent = (PAIR[0], "2024-03-31")
    pairs = (absent, PAIR, (PAIR[0], "2025-09-30"), ("600002.SH", PERIOD))
    for store in (reference, target):
        store.initialize()
        with closing(store.connect()) as conn, conn:
            for pair in pairs:
                _insert_fact(conn, *pair)
        store.refresh_pairs([absent])
        with closing(store.connect()) as conn, conn:
            conn.execute("DELETE FROM financial_facts WHERE instrument_id = ? AND report_period = ?", absent)
    start = perf_counter()
    for pair in pairs:
        reference.refresh_pairs([pair])
    reference_elapsed = perf_counter() - start
    calls = []
    load_calendar = FinancialPitPanelStore._load_trading_days
    load_valuations = FinancialPitPanelStore._load_valuation_shares
    publish = FinancialPitPanelStore.refresh_disclosure_batch
    sizes = []

    async def count_batch(self, dirty, generations):
        sizes.append(len(generations))
        await publish(self, dirty, generations)

    monkeypatch.setattr(FinancialPitPanelStore, "refresh_disclosure_batch", count_batch)
    monkeypatch.setattr(FinancialPitPanelStore, "_load_trading_days", lambda self, **kw: (
        calls.append("calendar"), load_calendar(self, **kw),
    )[1])
    monkeypatch.setattr(FinancialPitPanelStore, "_load_valuation_shares", lambda self, ids, **kw: (
        calls.extend(ids), load_valuations(self, ids, **kw),
    )[1])
    cfg = _research_config(tmp_path)
    cfg.storage.quotes_db_path = target.quotes_db_path
    cfg.storage.valuation_db_path = target.valuation_db_path
    storage = _FakeStorage()
    storage.financials_db_path = target.db_path
    service = FinancialDisclosureIncrementalSyncService(
        db_ops=_FakeDbOps(), storage=storage, research_config=cfg,
        announcement_service=_FakeAnnouncementService([]),
    )

    async def no_instruments(*args, **kwargs):
        return []

    monkeypatch.setattr(service, "_load_active_instruments", no_instruments)
    dirty = DisclosurePitDirty(target.db_path)
    with dirty.disclosure_write(absent):
        pass
    asyncio.run(service.sync(exchanges=["SSE"]))
    assert calls == []
    for pair in pairs:
        with dirty.disclosure_write(pair):
            pass
    sizes.clear()
    start = perf_counter()
    assert asyncio.run(service.sync(exchanges=["SSE"]))["candidate_count"] == 0
    print(f"fixture: gate={batch_enabled}, pairs={len(pairs)}, recovery={perf_counter()-start:.3f}s, "
          f"ordinary single-pair reference={reference_elapsed:.3f}s, external loads={len(calls)}")
    if batch_enabled:
        assert sizes == [4]
        assert calls == ["calendar", PAIR[0], "600002.SH"]
    else:
        assert sizes == [1, 1, 1, 1]
        assert calls == ["calendar", PAIR[0], "calendar", PAIR[0], "calendar", "600002.SH"]
    assert dirty.pending(25) == {}
    sql = "SELECT * FROM financial_pit_panel ORDER BY instrument_id, report_period"
    with closing(reference.connect()) as left, closing(target.connect()) as right:
        assert left.execute(sql).fetchall() == right.execute(sql).fetchall()


@pytest.mark.parametrize("source", ["calendar", "valuation"])
@pytest.mark.parametrize("ordinary_publish", [False, True])
def test_batch_revalidates_shared_external_inputs_between_pairs(
    tmp_path, monkeypatch, source, ordinary_publish,
):
    from research.financial_pit_dirty import DisclosurePitDirty

    financials, quotes, valuation = _make_dbs(tmp_path)
    batch = FinancialPitPanelStore(financials, quotes, valuation)
    ordinary = FinancialPitPanelStore(financials, quotes, valuation)
    batch.initialize()
    later = (PAIR[0], "2026-03-31")
    dirty = DisclosurePitDirty(financials)
    with closing(sqlite3.connect(quotes)) as conn, conn:
        conn.execute("INSERT INTO trading_calendar VALUES ('SSE', '2026-05-05', 1)")
    with closing(sqlite3.connect(valuation)) as conn, conn:
        conn.executemany(
            "INSERT INTO valuation_history VALUES (?, ?, 10, 1000)",
            [(PAIR[0], "2026-01-01"), (PAIR[0], "2026-04-01")],
        )
    with closing(batch.connect()) as conn, conn:
        for pair in (PAIR, later):
            _insert_fact(conn, *pair)
    for pair in (PAIR, later):
        with dirty.disclosure_write(pair):
            pass
    column, old, new = (
        ("effective_at", "2026-05-05", "2026-05-04") if source == "calendar"
        else ("shares_outstanding", 100, 200)
    )

    def read(pair):
        with closing(batch.connect()) as conn:
            row = conn.execute(
                f"SELECT {column} FROM financial_pit_panel WHERE instrument_id=? AND report_period=?", pair
            ).fetchone()
        return row[0] if row else None

    observed = []

    def external_commit():
        observed.append(read(PAIR))
        if source == "calendar":
            with closing(sqlite3.connect(quotes)) as conn, conn:
                conn.execute("INSERT INTO trading_calendar VALUES ('SSE', '2026-05-04', 1)")
        else:
            with closing(sqlite3.connect(valuation)) as conn, conn:
                conn.execute("UPDATE valuation_history SET market_cap=2000")
        if ordinary_publish:
            ordinary.refresh_pairs([later])
            observed.append(read(later))

    write = batch._write_pair

    def write_then_schedule(conn, pair, row):
        write(conn, pair, row)
        if pair == PAIR:
            asyncio.get_running_loop().call_soon(external_commit)

    monkeypatch.setattr(batch, "_write_pair", write_then_schedule)
    asyncio.run(batch.refresh_disclosure_batch(dirty, dirty.pending(25)))
    assert observed == ([old, new] if ordinary_publish else [old])
    if ordinary_publish or later not in dirty.pending(25):
        assert read(later) == new
    else:
        assert read(later) is None
        asyncio.run(batch.refresh_disclosure_batch(dirty, dirty.pending(25)))
        assert read(later) == new
    assert PAIR not in dirty.pending(25)


@pytest.mark.parametrize("journal", ["DELETE", "WAL"])
@pytest.mark.parametrize("layout", ["separate", "shared-symlink", "financial-symlink"])
def test_external_writers_cannot_commit_in_panel_commit_or_ack_window(tmp_path, monkeypatch, journal, layout):
    from contextlib import contextmanager

    from research.financial_pit_dirty import DisclosurePitDirty

    financials, quotes, valuation = _make_dbs(tmp_path)
    if layout != "separate":
        combined = quotes if layout == "shared-symlink" else financials
        if combined == financials:
            with closing(sqlite3.connect(financials)) as conn, conn:
                conn.execute("CREATE TABLE trading_calendar(exchange, date, is_trading_day)")
            quotes = tmp_path / "calendar-link.db"
            quotes.symlink_to(financials)
        with closing(sqlite3.connect(combined)) as conn, conn:
            conn.execute("CREATE TABLE valuation_history(instrument_id, as_of_date, close_price, market_cap)")
        valuation = tmp_path / "valuation-link.db"
        valuation.symlink_to(combined)
    for path in {Path(p).resolve() for p in (financials, quotes, valuation)}:
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute(f"PRAGMA journal_mode={journal}").fetchone()[0] == journal.lower()
    writes = (
        (quotes.resolve(), "INSERT INTO trading_calendar VALUES ('SSE', '2026-05-04', 1)"),
        (valuation.resolve(), "UPDATE valuation_history SET market_cap=2000"),
    )
    with closing(sqlite3.connect(quotes.resolve())) as conn, conn:
        conn.execute("INSERT INTO trading_calendar VALUES ('SSE', '2026-05-05', 1)")
    with closing(sqlite3.connect(valuation.resolve())) as conn, conn:
        conn.execute("INSERT INTO valuation_history VALUES (?, '2026-01-01', 10, 1000)", (PAIR[0],))
    store = FinancialPitPanelStore(financials, quotes, valuation)
    store.initialize()
    with closing(store.connect()) as conn, conn:
        _insert_fact(conn, *PAIR)
    dirty = DisclosurePitDirty(financials)
    with dirty.disclosure_write(PAIR):
        pass
    initial = dirty.pending(25)
    observed = []

    def try_writers(seam, commands):
        for path, sql in commands:
            with closing(sqlite3.connect(path, timeout=0)) as writer:
                try:
                    with writer:
                        writer.execute(sql)
                except sqlite3.OperationalError as exc:
                    observed.append((seam, exc.sqlite_errorcode))
                else:
                    observed.append((seam, "committed"))

    connect = store.connect
    def traced_panel():
        conn = connect()
        conn.set_trace_callback(lambda sql: try_writers("panel commit", writes) if sql == "COMMIT" else None)
        return conn

    connect_queue = dirty._connect
    @contextmanager
    def traced_ack(**kwargs):
        with connect_queue(**kwargs) as conn:
            if layout != "financial-symlink":
                conn.set_trace_callback(lambda sql: try_writers("marker ack", writes) if sql == "COMMIT" else None)
            yield conn

    monkeypatch.setattr(store, "connect", traced_panel)
    monkeypatch.setattr(dirty, "_connect", traced_ack)
    asyncio.run(store.refresh_disclosure_batch(dirty, initial))
    # The financial writer lock itself fences same-file sources through the PIT
    # commit; only physically external reservations remain necessary at ack.
    assert observed[:2] == [("panel commit", sqlite3.SQLITE_BUSY)] * 2
    if layout != "financial-symlink":
        assert observed[2:] == [("marker ack", sqlite3.SQLITE_BUSY)] * 2
    assert dirty.pending(25) == {}
    with closing(connect()) as conn:
        assert tuple(conn.execute("SELECT effective_at, shares_outstanding FROM financial_pit_panel").fetchone()) == ("2026-05-05", 100)
    # No reservations leak past acknowledgement.
    try_writers("released", writes)
    assert observed[-2:] == [("released", "committed")] * 2


def test_busy_external_writer_defers_publication_and_releases_other_reservations(tmp_path):
    from research.financial_pit_dirty import DisclosurePitDirty

    financials, quotes, valuation = _make_dbs(tmp_path)
    # Both reads can succeed in the presence of this RESERVED writer. Reserve
    # the lexically later source so the earlier one must also be unwound.
    assert quotes.resolve() < valuation.resolve()
    store = FinancialPitPanelStore(financials, quotes, valuation)
    store.initialize()
    with closing(store.connect()) as conn, conn:
        _insert_fact(conn, *PAIR)
    dirty = DisclosurePitDirty(financials)
    with dirty.disclosure_write(PAIR):
        pass
    with closing(sqlite3.connect(valuation, timeout=0)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        asyncio.run(store.refresh_disclosure_batch(dirty, dirty.pending(25)))
        assert list(dirty.pending(25)) == [PAIR]
        with closing(store.connect()) as conn:
            assert conn.execute("SELECT count(*) FROM financial_pit_panel").fetchone()[0] == 0
        with closing(sqlite3.connect(quotes, timeout=0)) as other:
            other.execute("BEGIN IMMEDIATE")
    asyncio.run(store.refresh_disclosure_batch(dirty, dirty.pending(25)))
    assert dirty.pending(25) == {}


@pytest.mark.parametrize("unfenceable", ["missing", "hard-link"])
def test_queue_keeps_intent_when_configured_source_cannot_be_fenced(tmp_path, unfenceable):
    from research.financial_pit_dirty import DisclosurePitDirty

    financials, quotes, valuation = _make_dbs(tmp_path)
    other = tmp_path / "calendar-alias.db"
    if unfenceable == "missing":
        quotes.unlink()
    else:
        other.hardlink_to(quotes)
    store = FinancialPitPanelStore(financials, quotes, valuation)
    store.initialize()
    with closing(store.connect()) as conn, conn:
        _insert_fact(conn, *PAIR)
    dirty = DisclosurePitDirty(financials)
    with dirty.disclosure_write(PAIR):
        pass
    asyncio.run(store.refresh_disclosure_batch(dirty, dirty.pending(25)))
    assert list(dirty.pending(25)) == [PAIR]
    with closing(store.connect()) as conn:
        assert conn.execute("SELECT count(*) FROM financial_pit_panel").fetchone()[0] == 0

    if unfenceable == "missing":
        with closing(sqlite3.connect(quotes)) as conn, conn:
            conn.execute("CREATE TABLE trading_calendar(exchange, date, is_trading_day)")
    else:
        other.unlink()
    asyncio.run(store.refresh_disclosure_batch(dirty, dirty.pending(25)))
    assert dirty.pending(25) == {}


def test_ordinary_multi_pair_refresh_does_not_commit_a_mixed_calendar(tmp_path, monkeypatch):
    financials, quotes, valuation = _make_dbs(tmp_path)
    ordinary = FinancialPitPanelStore(financials, quotes, valuation)
    ordinary.initialize()
    other = ("600002.SH", PERIOD)
    with closing(ordinary.connect()) as conn, conn:
        for pair in (PAIR, other):
            _insert_fact(conn, *pair)
    with closing(sqlite3.connect(quotes)) as conn, conn:
        conn.execute("INSERT INTO trading_calendar VALUES ('SSE', '2026-05-05', 1)")
    write = ordinary._write_pair

    def write_interleaved(conn, pair, row):
        write(conn, pair, row)
        if pair == PAIR:
            with closing(sqlite3.connect(quotes)) as quotes_conn, quotes_conn:
                quotes_conn.execute("INSERT INTO trading_calendar VALUES ('SSE', '2026-05-04', 1)")

    monkeypatch.setattr(ordinary, "_write_pair", write_interleaved)
    with pytest.raises(RuntimeError, match="external inputs changed"):
        ordinary.refresh_pairs([PAIR, other])
    with closing(ordinary.connect()) as conn:
        assert conn.execute("SELECT count(*) FROM financial_pit_panel").fetchone()[0] == 0
