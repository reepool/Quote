"""Offline unit tests for Phase 2 Milestone 5:
- Plan A cross-process BatchRunFileLock (skipped_already_running + read-only non-blocking)
- Dynamic fiscal_year='auto' resolution & multi-FY per-company ascending Sequencing Guard
- Unified update_strategy='auto' routing (initial / I1 / F1 / F2 + BusinessRegime + mode budgets)
- change_tiers filtering & S4 R0/R1/F1 + S4b pre-pass integration
- Decoupled post-publish cross-year reconciliation failure resilience
- Telegram /run extended list & scalar parameter parsing + progress card formatting
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest

from research.company_profile.batch_auto_orchestrator import (
    BATCH_LOCK_FILENAME,
    MODE_BUDGETS,
    BatchRunFileLock,
    build_auto_company_execution_context,
    format_skipped_lock_message,
    normalize_change_tiers,
    reconcile_published_cross_year_snapshot,
    resolve_target_fiscal_years,
    run_auto_revision_prepass,
)
from research.company_profile.batch_candidates import BatchCandidate, CompanyBatchOutcome
from research.company_profile.batch_runner import (
    format_batch_progress_message,
    run_company_profile_annual_batch,
)
from research.company_profile.change_triage import ChangeTriageReport
from research.company_profile.record_models import COMMON_CORE_STORAGE_NAMESPACE
from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileStageRuntime
from research.company_profile.workpaper_llm import workpaper_processing_identity
from tests.unit.test_research.test_company_profile_workpaper import PAGES, _Provider, _report
from tests.unit.test_research.test_company_profile_workpaper_delivery import model_review
from utils.task_manager.handler_modules.core import CoreHandlerMixin


def _init_db(db_dir: Path, *, max_fy: int = 2025, rows: list[tuple[Any, ...]] = ()) -> tuple[Path, Path]:
    db_dir.mkdir(parents=True, exist_ok=True)
    qdb = db_dir / "quotes.db"
    rdb = db_dir / "research.db"
    with sqlite3.connect(str(qdb)) as conn:
        conn.execute(
            "CREATE TABLE instruments (instrument_id TEXT, name TEXT, exchange TEXT,"
            " instrument_type TEXT, status TEXT, is_active INTEGER, is_st INTEGER,"
            " listed_date TEXT, delisted_date TEXT)"
        )
        conn.execute("INSERT INTO instruments VALUES ('600701.SH', '甲公司', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.execute("INSERT INTO instruments VALUES ('600702.SH', '乙公司', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.execute("INSERT INTO instruments VALUES ('600703.SH', '丙公司', 'SSE', 'stock', 'active', 1, 0, '2015-01-01', NULL)")
        conn.commit()
    with sqlite3.connect(str(rdb)) as conn:
        conn.execute(
            "CREATE TABLE effective_annual_reports ("
            "asset_id TEXT, instrument_id TEXT, fiscal_year INTEGER, report_period TEXT,"
            "announcement_id TEXT, attachment_id TEXT, version_id TEXT, content_hash TEXT,"
            "source TEXT, source_announcement_id TEXT, published_at TEXT, document_family TEXT,"
            "variant TEXT, is_full_report INTEGER, decision_state TEXT, availability TEXT,"
            "visibility_state TEXT)"
        )
        conn.execute(
            "CREATE TABLE official_document_blobs ("
            "content_hash TEXT PRIMARY KEY, canonical_path TEXT, content_length INTEGER,"
            "integrity_status TEXT, signature_status TEXT, first_available_at TEXT)"
        )
        conn.execute(
            "CREATE TABLE official_announcements ("
            "announcement_id TEXT PRIMARY KEY, instrument_id TEXT, source_announcement_id TEXT,"
            "title TEXT, published_at TEXT)"
        )
        conn.execute(
            "CREATE TABLE official_announcement_attachments ("
            "attachment_id TEXT PRIMARY KEY, announcement_id TEXT, metadata_json TEXT)"
        )
        conn.execute(
            "CREATE TABLE official_attachment_versions ("
            "version_id TEXT PRIMARY KEY, attachment_id TEXT, content_hash TEXT)"
        )
        conn.execute(
            "CREATE TABLE official_annual_report_decisions ("
            "decision_id TEXT, instrument_id TEXT, fiscal_year INTEGER, decision_kind TEXT,"
            "predecessor_content_hash TEXT, replacement_content_hash TEXT)"
        )
        for r in rows:
            conn.execute(
                "INSERT INTO effective_annual_reports VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", r
            )
        conn.commit()
    return qdb, rdb


def _make_cand(code: str, fy: int, content_hash: str, pdf_path: Path) -> BatchCandidate:
    return BatchCandidate(
        instrument_id=code, name=code, exchange=code.split(".")[-1], fiscal_year=fy,
        asset_id=f"asset-{code}-{fy}", report_period=f"{fy}-12-31",
        announcement_id=f"ann-{code}-{fy}", attachment_id=f"att-{code}-{fy}",
        version_id=f"ver-{code}-{fy}", content_hash=content_hash, source="cninfo",
        source_announcement_id=f"src-{code}-{fy}", published_at=f"{fy + 1}-04-20T00:00:00+00:00",
        variant="original", canonical_path=str(pdf_path), content_length=100,
        integrity_status="valid", signature_status="valid_pdf",
        first_available_at=f"{fy + 1}-04-20T00:00:00+00:00",
    )


def _persist_reviewed_record(output_root: Path, *, work_id: str, code: str, fy: int, doc_ver: str):
    writer = CompanyProfileResearchWriter(output_root)
    rt = CompanyProfileStageRuntime(writer=writer, provider=_Provider())
    rep = _report().model_copy(
        update={
            "instrument_id": code,
            "report_period": f"{fy}-12-31",
            "published_at": f"{fy + 1}-04-20T00:00:00+00:00",
            "document_version": doc_ver,
        }
    )
    proc = dict(workpaper_processing_identity(real=False))
    item = {"work_id": work_id, "report": rep, "pages": PAGES, "processing_identity": proc}
    for stage in ("acquire", "parse", "semantic", "verify", "publish"):
        assert rt.run_stage(stage, item)["status"] == "success"
    from research.company_profile.record_models import CompanyProfileRuntimeRecordV3

    rec = CompanyProfileRuntimeRecordV3.model_validate_json(writer.latest_path().read_bytes())
    rec = rec.model_copy(update={"workpaper": model_review(rec.workpaper, status="completed")})
    writer.persist(rec)
    return rec


def test_batch_run_file_lock_plan_a_cross_process_and_readonly_bypass(tmp_path):
    """Plan A: cross-process contention returns skipped_already_running; dry_run/triage_only bypass."""
    out = tmp_path / "out"
    ckpt = tmp_path / "ckpt"
    db_dir = tmp_path / "db"
    _init_db(db_dir)
    out.mkdir(parents=True, exist_ok=True)
    progress_file = ckpt / "batch_progress.json"
    progress_file.parent.mkdir(parents=True, exist_ok=True)
    sentinel_progress = {"phase": "running", "run_id": "holder-run-1", "completed": 7}
    progress_file.write_text(json.dumps(sentinel_progress), encoding="utf-8")

    # Spawn a real child process holding the flock on output_root/.company_profile_batch.lock.
    lock_script = (
        "import fcntl, json, os, sys, time; from pathlib import Path; "
        "p = Path(sys.argv[1]); p.parent.mkdir(parents=True, exist_ok=True); "
        "fd = os.open(str(p), os.O_CREAT | os.O_RDWR, 0o644); "
        "fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB); "
        "os.ftruncate(fd, 0); os.lseek(fd, 0, os.SEEK_SET); "
        "os.write(fd, json.dumps({'pid': os.getpid(), 'run_id': 'holder-run-1', 'started_at': '2027-01-01T01:30:00+08:00', 'fiscal_years': [2026]}).encode()); "
        "os.fsync(fd); print('LOCKED', flush=True); "
        "sys.stdin.readline(); fcntl.flock(fd, fcntl.LOCK_UN); os.close(fd)"
    )
    lock_path = out / BATCH_LOCK_FILENAME
    proc = subprocess.Popen(
        [sys.executable, "-c", lock_script, str(lock_path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout.readline().strip() == "LOCKED"
        alerts: list[str] = []

        async def _cb(msg: str) -> None:
            alerts.append(msg)

        # 1. Overlapping normal run returns skipped_already_running and does NOT touch batch_progress.json.
        res = asyncio.run(
            run_company_profile_annual_batch(
                fiscal_year=2025,
                update_strategy="auto",
                output_root=out,
                checkpoint_root=ckpt,
                db_dir=db_dir,
                progress_callback=_cb,
            )
        )
        assert res["status"] == "skipped_already_running"
        assert res["phase"] == "skipped_already_running"
        assert res["lock_holder"]["run_id"] == "holder-run-1"
        assert res["lock_holder"]["pid"] == proc.pid
        assert json.loads(progress_file.read_text(encoding="utf-8")) == sentinel_progress
        assert len(alerts) == 1 and "skipped_already_running" in alerts[0]

        # 2. Read-only dry_run=True succeeds without blocking on the lock.
        dry_res = asyncio.run(
            run_company_profile_annual_batch(
                fiscal_year=2025,
                dry_run=True,
                output_root=out,
                checkpoint_root=ckpt,
                db_dir=db_dir,
            )
        )
        assert dry_res["status"] == "dry_run"

        # 3. Read-only triage_only succeeds without blocking on the lock.
        tri_res = asyncio.run(
            run_company_profile_annual_batch(
                fiscal_year=2025,
                update_strategy="triage_only",
                output_root=out,
                checkpoint_root=ckpt,
                db_dir=db_dir,
            )
        )
        assert tri_res["status"] == "success"
    finally:
        proc.stdin.write("done\n")
        proc.stdin.flush()
        proc.wait(timeout=5)

    # Lock file remains on disk (never unlinked); new acquire succeeds cleanly and keeps inode.
    inode_before = lock_path.stat().st_ino
    lk = BatchRunFileLock(out)
    ok, holder = lk.acquire(run_id="after-release", fiscal_years=[2026])
    assert ok is True and holder["run_id"] == "after-release"
    lk.release()
    assert lock_path.exists()
    assert lock_path.stat().st_ino == inode_before
    assert "skipped_already_running" in format_skipped_lock_message(holder, run_id="r2", fiscal_years=[2026])


def test_resolve_target_fiscal_years_and_multi_fy_sequencing_guard(tmp_path):
    """fiscal_year='auto' resolves MAX(fy) dynamically; multi-FY runs serial per company & parallel across."""
    db_dir = tmp_path / "db"
    out = tmp_path / "out"
    ckpt = tmp_path / "ckpt"
    pdf = tmp_path / "dummy.pdf"
    pdf.write_bytes(b"%PDF-1.4\n")
    rows = [
        ("a1", "600701.SH", 2025, "2025-12-31", "n1", "t1", "v1", "h1-25", "cninfo", "s1", "2026-04-20T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
        ("a2", "600701.SH", 2026, "2026-12-31", "n2", "t2", "v2", "h1-26", "cninfo", "s2", "2027-04-20T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
        ("b1", "600702.SH", 2025, "2025-12-31", "n3", "t3", "v3", "h2-25", "cninfo", "s3", "2026-04-20T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
        ("b2", "600702.SH", 2026, "2026-12-31", "n4", "t4", "v4", "h2-26", "cninfo", "s4", "2027-04-20T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
    ]
    _, rdb = _init_db(db_dir, rows=rows)
    with sqlite3.connect(str(rdb)) as conn:
        for h in ("h1-25", "h1-26", "h2-25", "h2-26"):
            conn.execute("INSERT INTO official_document_blobs VALUES (?,?,100,'valid','valid_pdf','2026-04-20')", (h, str(pdf)))
        conn.commit()

    # Dynamic fiscal_year="auto" resolves [2026].
    assert resolve_target_fiscal_years("auto", db_dir=db_dir, output_root=out) == [2026]
    assert resolve_target_fiscal_years(None, db_dir=tmp_path / "missing_db", now_sh=datetime(2027, 3, 1, tzinfo=timezone.utc)) == [2026]
    assert resolve_target_fiscal_years("2025,2026") == [2025, 2026]
    assert resolve_target_fiscal_years(None, fiscal_years=["2026", "2025", "2025"]) == [2025, 2026]
    assert resolve_target_fiscal_years(2025) == [2025]

    # Multi-FY sequencing: A FY25 & B FY25 run concurrently; A FY26 waits for A FY25;
    # B FY25 fails -> B FY26 is skipped cleanly with prior_fy_failed:FY2025.
    events: list[tuple[str, int, str]] = []
    both_fy25_started = asyncio.Event()
    fy25_seen: set[str] = set()

    async def _exec(cand: BatchCandidate, _out: Path, _ckpt: Path):
        events.append((cand.instrument_id, cand.fiscal_year, "start"))
        if cand.fiscal_year == 2025:
            fy25_seen.add(cand.instrument_id)
            if len(fy25_seen) == 2:
                both_fy25_started.set()
            await asyncio.wait_for(both_fy25_started.wait(), timeout=2.0)
        if cand.instrument_id == "600702.SH" and cand.fiscal_year == 2025:
            events.append((cand.instrument_id, cand.fiscal_year, "fail"))
            return CompanyBatchOutcome(
                instrument_id=cand.instrument_id, name=cand.name, outcome="failed",
                elapsed_seconds=0.01, error="synthetic_fy25_failure",
            )
        events.append((cand.instrument_id, cand.fiscal_year, "done"))
        return CompanyBatchOutcome(
            instrument_id=cand.instrument_id, name=cand.name, outcome="succeeded",
            elapsed_seconds=0.01, review_status="completed",
        )

    res = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_years=[2025, 2026],
            concurrency=4,
            launch_stagger_seconds=0.0,
            update_strategy="auto",
            skip_existing=False,
            output_root=out,
            checkpoint_root=ckpt,
            db_dir=db_dir,
            company_executor=_exec,
            notify_on_complete=False,
        )
    )
    assert res["status"] == "partial"
    assert res["succeeded"] == 2
    assert res["failed"] == 2
    # Company A FY2025 completed strictly before A FY2026 started.
    idx_a25_done = events.index(("600701.SH", 2025, "done"))
    idx_a26_start = events.index(("600701.SH", 2026, "start"))
    assert idx_a25_done < idx_a26_start
    # Company B FY2026 never started; recorded as prior_fy_failed:FY2025.
    assert ("600702.SH", 2026, "start") not in events
    assert any(f["instrument_id"] == "600702.SH" and "prior_fy_failed:FY2025" in f["reason"] for f in res["recent_failures"])


def test_auto_routing_change_tiers_s4_prepass_and_reconciliation_resilience(tmp_path):
    """Unified auto routing (initial/I1/F2 + budgets), change_tiers, S4 R0/S4b, decoupled reconcile."""
    db_dir = tmp_path / "db"
    out = tmp_path / "out"
    ckpt = tmp_path / "ckpt"
    pdf = tmp_path / "rep.pdf"
    pdf.write_bytes(b"%PDF-1.4\n")
    _init_db(db_dir)

    # 1. change_tiers normalization
    assert normalize_change_tiers("tier_1,tier_3_regime_reset,initial") == frozenset(
        {"tier_1_routine", "tier_3_regime_reset", "initial"}
    )
    assert normalize_change_tiers(None) is None
    with pytest.raises(ValueError, match="Unsupported change_tier"):
        normalize_change_tiers("bogus_tier")

    # 2. New company -> initial (35 req / 15M tok)
    cand_new = _make_cand("600701.SH", 2025, "h-new", pdf)
    ctx_new = build_auto_company_execution_context(cand_new, output_root=out, db_dir=db_dir)
    assert ctx_new.update_mode == "initial"
    assert ctx_new.change_tier == "initial"
    assert ctx_new.company_budget["physical_requests"] == MODE_BUDGETS["initial"]["physical_requests"] == 35
    assert ctx_new.company_budget["tokens"] == 15_000_000

    # 3. Existing company -> I1 (20 req / 8M tok + prior_sections + number-free i1_prior_context)
    _persist_reviewed_record(out, work_id="w-600702-fy24", code="600702.SH", fy=2024, doc_ver="h-702-24")
    cand_i1 = _make_cand("600702.SH", 2025, "h-702-25", pdf)
    fake_i1 = ChangeTriageReport(
        instrument_id="600702.SH",
        fiscal_year=2025,
        prior_fiscal_year=2024,
        policy_version="annual_change_triage.v1",
        change_tier="tier_1_routine",
        planned_update_mode="I1",
        is_st=False,
        degraded_dimensions=(),
        negated_boilerplate_hits=(),
        signals=(),
        reasons=("routine_annual_update",),
    )
    with patch("research.company_profile.change_triage.ChangeTriageEngine.triage_batch", return_value=[fake_i1]):
        ctx_i1 = build_auto_company_execution_context(cand_i1, output_root=out, db_dir=db_dir)
    assert ctx_i1.update_mode == "I1"
    assert ctx_i1.company_budget["physical_requests"] == 20
    assert ctx_i1.company_budget["tokens"] == 8_000_000
    assert ctx_i1.cross_year_strategy is not None
    assert ctx_i1.cross_year_strategy["prior_sections"]
    assert "i1_prior_context" in ctx_i1.cross_year_strategy

    # 4. Existing restructuring company -> F2 (clean-slate + BusinessRegime metadata)
    fake_f2 = ChangeTriageReport(
        instrument_id="600702.SH",
        fiscal_year=2025,
        prior_fiscal_year=2024,
        policy_version="annual_change_triage.v1",
        change_tier="tier_3_regime_reset",
        planned_update_mode="F2",
        is_st=False,
        degraded_dimensions=(),
        negated_boilerplate_hits=(),
        signals=(),
        reasons=("major_asset_restructuring",),
    )
    with patch("research.company_profile.change_triage.ChangeTriageEngine.triage_batch", return_value=[fake_f2]):
        ctx_f2 = build_auto_company_execution_context(cand_i1, output_root=out, db_dir=db_dir)
    assert ctx_f2.update_mode == "F2"
    assert ctx_f2.change_tier == "tier_3_regime_reset"
    assert ctx_f2.regime_summary is not None
    assert "i1_prior_context" not in (ctx_f2.cross_year_strategy or {})
    assert ctx_f2.cross_year_strategy["regime"]["regime_id"] == ctx_f2.regime_summary["regime_id"]

    # 5. Decoupled post-publish reconciliation failure NEVER rolls back published V3 snapshot.
    _persist_reviewed_record(out, work_id="w-600702-fy25", code="600702.SH", fy=2025, doc_ver="h-702-25")
    snap_path = out / COMMON_CORE_STORAGE_NAMESPACE / "w-600702-fy25.json"
    assert snap_path.is_file()
    with patch(
        "research.company_profile.batch_auto_orchestrator.reconcile_cross_year_profiles",
        side_effect=RuntimeError("synthetic_reconcile_boom"),
    ):
        recon = reconcile_published_cross_year_snapshot(cand_i1, output_root=out, update_mode="I1", new_full_pages=[])
    assert recon["reconciliation_status"] == "failed_pending_retry"
    assert "synthetic_reconcile_boom" in recon["error"]
    assert snap_path.is_file()  # Snapshot strictly preserved!

    # 6. Integrated S4 R0 pre-pass completes revision at 0 LLM & skips boilerplate S4b notice.
    disc_mock = {
        "pending_full_revisions": [
            {
                "instrument_id": "600702.SH",
                "fiscal_year": 2024,
                "content_hash": "h-702-24-rev",
                "predecessor_content_hash": "h-702-24",
                "prior_pdf_path": str(pdf),
                "new_pdf_path": str(pdf),
                "published_at": "2025-06-01T00:00:00+00:00",
                "companion_notices": [],
                "skipped_intermediate_versions": [],
                "asset_decision_id": "dec-1",
                "is_retroactive_prior_year": False,
            }
        ],
        "pending_standalone_notices": [
            {
                "instrument_id": "600702.SH",
                "fiscal_year": 2024,
                "announcement_id": "ann-boiler",
                "canonical_path": str(pdf),
            }
        ],
        "skipped_current": 0,
    }
    fake_r0 = SimpleNamespace(
        status="completed", actual_mode="R0", llm_calls=0,
        evolution_id="evo-r0-1", reconciliation_status="completed",
    )
    with (
        patch("research.company_profile.batch_auto_orchestrator.discover_pending_revisions", return_value=disc_mock),
        patch("research.company_profile.batch_auto_orchestrator.run_same_year_revision", return_value=fake_r0),
        patch("research.company_profile.batch_auto_orchestrator._extract_full_plain_pages", return_value=[{"page": 1, "text": "仅修正封面页码错别字"}]),
    ):
        pre = run_auto_revision_prepass(
            target_fiscal_years=[2024],
            db_dir=db_dir,
            output_root=out,
            checkpoint_root=ckpt,
            page_extractor=lambda *a, **k: list(PAGES),
        )
    assert ("600702.SH", 2024, "h-702-24-rev") in pre.completed_keys
    assert pre.summary["completed_r0"] == 1
    assert pre.summary["s4b_no_impact_skipped"] == 1


def test_telegram_extended_params_and_progress_card_formatting():
    """Telegram /run parses change_tiers & fiscal_years and card renders Phase 2 stats safely."""
    mixin = CoreHandlerMixin()
    parsed = mixin._parse_run_runtime_parameters(
        [
            "fiscal_years=2025,2026",
            "change_tiers=tier_1,tier_2",
            "fiscal_year=auto",
            "update_strategy=auto",
            "include_delisted_backfill=true",
        ]
    )
    assert parsed == {
        "fiscal_years": ["2025", "2026"],
        "change_tiers": ["tier_1", "tier_2"],
        "fiscal_year": "auto",
        "update_strategy": "auto",
        "include_delisted_backfill": True,
    }
    card = format_batch_progress_message(
        {
            "phase": "completed",
            "fiscal_year": 2026,
            "fiscal_years": [2025, 2026],
            "update_strategy": "auto",
            "change_tiers": ["tier_1_routine", "tier_2_structural"],
            "mode_counts": {"I1": 10, "F1": 2, "R0": 1},
            "auto_revisions_summary": {"completed_r0": 1, "completed_r1": 0, "s4b_completed": 0, "escalated_f1": 0},
            "reconciliation_failed_count": 1,
            "run_id": "cp-m5",
            "target_count": 13,
            "completed": 13,
            "succeeded": 13,
        }
    )
    assert "2025,2026" in card
    assert "`tier_1_routine,tier_2_structural`" in card
    assert "S4预通道" in card
    assert "`failed_pending_retry`" in card


def test_round1_audit_regressions_a1_to_a6(tmp_path, monkeypatch):
    """Round 1 audit regressions covering A1, A2, A3, A4, A5, and A6."""
    from research.company_profile.batch_auto_orchestrator import (
        _exchange_code,
        _load_records_for_instrument_fy,
        prepare_batch_worklist,
    )

    db_dir = tmp_path / "db"
    out = tmp_path / "out"
    ckpt = tmp_path / "ckpt"
    pdf = tmp_path / "rep.pdf"
    pdf.write_bytes(b"%PDF-1.4\n")
    rows = [
        ("a1", "600701.SH", 2025, "2025-12-31", "n1", "t1", "v1", "h1", "cninfo", "s1", "2026-04-20T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
        ("a2", "600702.SH", 2025, "2025-12-31", "n2", "t2", "v2", "h2", "cninfo", "s2", "2026-04-20T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
    ]
    _, rdb = _init_db(db_dir, rows=rows)
    with sqlite3.connect(str(rdb)) as conn:
        for h in ("h1", "h2"):
            conn.execute("INSERT INTO official_document_blobs VALUES (?,?,100,'valid','valid_pdf','2026-04-20')", (h, str(pdf)))
        conn.commit()
    _persist_reviewed_record(out, work_id="w-701-25", code="600701.SH", fy=2025, doc_ver="h1-old")

    # A2: exchange mapping matches batch_candidates._EXCHANGE_ALIASES / _normalize_exchanges (SH/SZ/BJ)
    from research.company_profile.batch_candidates import _normalize_exchanges

    assert _exchange_code("600701.SH") == "SH"
    assert _exchange_code("000001.SZ") == "SZ"
    assert _exchange_code("920039.BJ") == "BJ"
    assert _exchange_code("600701.SH") in _normalize_exchanges("SSE")
    assert _exchange_code("000001.SZ") in _normalize_exchanges("SZSE")
    assert _exchange_code("920039.BJ") in _normalize_exchanges("BSE")

    # A1 + A2 + A4: prepare_batch_worklist forwards normalized exchanges/instrument_ids,
    # S4b impact_confirmed calls execute_s4b_correction_addendum, R1 escalation -> tier_4_revision,
    # and limit=2 caps prepass + pending <= 2.
    captured_pre: dict[str, Any] = {}
    disc_payload = {
        "pending_full_revisions": [
            {
                "instrument_id": "600701.SH", "fiscal_year": 2025, "content_hash": "h1-new",
                "predecessor_content_hash": "h1-old", "prior_pdf_path": str(pdf), "new_pdf_path": str(pdf),
                "published_at": "2026-06-01T00:00:00+00:00", "companion_notices": [],
                "skipped_intermediate_versions": [], "asset_decision_id": "d1", "is_retroactive_prior_year": False,
            },
            {
                "instrument_id": "000001.SZ", "fiscal_year": 2025, "content_hash": "h-sz",
                "predecessor_content_hash": "h-sz-old", "prior_pdf_path": str(pdf), "new_pdf_path": str(pdf),
                "published_at": "2026-06-01T00:00:00+00:00", "companion_notices": [],
                "skipped_intermediate_versions": [], "asset_decision_id": "d2", "is_retroactive_prior_year": False,
            },
        ],
        "pending_standalone_notices": [
            {"instrument_id": "600701.SH", "fiscal_year": 2025, "announcement_id": "ann-imp", "canonical_path": str(pdf)},
        ],
        "skipped_current": 0,
    }
    s4b_called: list[str] = []

    def _fake_s4b(cons, **kw):
        s4b_called.append(kw["notice"]["announcement_id"])
        return SimpleNamespace(status="completed")

    fake_esc = SimpleNamespace(status="escalated_to_f1", actual_mode="F1", llm_calls=0, evolution_id=None, reconciliation_status="not_applicable")
    with (
        patch("research.company_profile.batch_auto_orchestrator.discover_pending_revisions", side_effect=lambda **kw: (captured_pre.update(kw) or disc_payload)),
        patch("research.company_profile.batch_auto_orchestrator.run_same_year_revision", return_value=fake_esc),
        patch("research.company_profile.batch_auto_orchestrator._extract_pages_safe", return_value=list(PAGES)),
        patch("research.company_profile.batch_auto_orchestrator._extract_full_plain_pages", return_value=[{"page": 1, "text": "主营业务及营业收入构成更正公告"}]),
        patch("research.company_profile.batch_auto_orchestrator.execute_s4b_correction_addendum", side_effect=_fake_s4b),
    ):
        wl = prepare_batch_worklist(
            target_fys=[2025], db_dir=db_dir, exchanges="SH", instrument_ids="600701.SH,600702.SH",
            st_policy="all_active_st", delisted_backfill=False, existing_versions={}, skip_exist=False,
            strategy="auto", tier_filter=None, with_correction_notices=True, with_prior_year_revisions=True,
            is_dry_run=False, lim=2, output_root=out, checkpoint_root=ckpt,
            revision_provider=object(), allow_live_rev_provider=False, llm_config=None, base_dir=None,
        )
    assert captured_pre["instrument_ids"] == ("600701.SH", "600702.SH")
    assert s4b_called == ["ann-imp"]
    assert ("600701.SH", 2025) in wl["prepass"].escalated_overrides
    assert wl["prepass"].escalated_overrides[("600701.SH", 2025)] == ("F1", "tier_4_revision")
    assert ("000001.SZ", 2025) not in wl["prepass"].escalated_overrides  # Filtered out by exchanges="SH"!
    assert len(wl["prepass"].outcomes) + len(wl["pending"]) <= 2

    # A1: revisions_only forwards revision_provider across target_fys.
    rev_seen: list[dict[str, Any]] = []
    fake_prov = object()

    def _fake_rev_batch(**kw):
        rev_seen.append(kw)
        return {"pending_full_revision_count": 0, "pending_standalone_notice_count": 0, "skipped_current": 1,
                "executed_r0_count": 0, "executed_r1_count": 0, "escalated_f1_count": 0}

    with patch("research.company_profile.revision_executor.discover_and_run_revisions_batch", side_effect=_fake_rev_batch):
        r_out = asyncio.run(
            run_company_profile_annual_batch(
                fiscal_years=[2024, 2025], update_strategy="revisions_only",
                dry_run=True, output_root=out, checkpoint_root=ckpt, db_dir=db_dir,
                revision_provider=fake_prov, notify_on_complete=False,
            )
        )
    assert r_out["status"] == "dry_run"
    assert [c["fiscal_year"] for c in rev_seen] == [2024, 2025]
    assert all(c["provider"] is fake_prov for c in rev_seen)

    # A3: incremental_only executes I1 context + post-publish reconciliation.
    seen_reconcile: list[str] = []

    async def _inc_exec(cand: BatchCandidate, _out: Path, _ckpt: Path):
        return CompanyBatchOutcome(
            instrument_id=cand.instrument_id, name=cand.name, outcome="succeeded",
            elapsed_seconds=0.01, review_status="completed", update_mode="I1",
        )

    with (
        patch("research.company_profile.cross_year_reconciler.filter_candidates_by_update_strategy", side_effect=lambda cands, **kw: list(cands)),
        patch("research.company_profile.batch_auto_orchestrator.reconcile_published_cross_year_snapshot", side_effect=lambda cand, **kw: (seen_reconcile.append(cand.instrument_id) or {"reconciliation_status": "completed", "evolution_id": "e1", "error": None})),
    ):
        inc_res = asyncio.run(
            run_company_profile_annual_batch(
                fiscal_year=2025, update_strategy="incremental_only",
                launch_stagger_seconds=0.0, skip_existing=False,
                output_root=out, checkpoint_root=ckpt, db_dir=db_dir,
                company_executor=_inc_exec, notify_on_complete=False,
            )
        )
    assert inc_res["status"] == "success"
    assert "600701.SH" in seen_reconcile

    # A5: When read index exists & returns 0 rows for an unprofiled IPO stock, NEVER glob the directory!
    from research.company_profile.reads import CompanyProfileReadService

    CompanyProfileReadService(out).ensure_index()
    glob_calls: list[str] = []
    orig_glob = Path.glob

    def _spy_glob(self: Path, pattern: str):
        if "company_profile_common_core.v1" in str(self):
            glob_calls.append(str(self))
        return orig_glob(self, pattern)

    monkeypatch.setattr(Path, "glob", _spy_glob)
    empty = _load_records_for_instrument_fy(out, "609999.SH", before_fiscal_year=2026)
    monkeypatch.setattr(Path, "glob", orig_glob)
    assert empty == []
    assert glob_calls == []

    # A6: dry_run=True + change_tiers=tier_4 previews pending revisions (0 writes).
    with patch("research.company_profile.batch_auto_orchestrator.discover_pending_revisions", return_value=disc_payload):
        dry_wl = prepare_batch_worklist(
            target_fys=[2025], db_dir=db_dir, exchanges="SH", instrument_ids=None,
            st_policy="all_active_st", delisted_backfill=False, existing_versions={}, skip_exist=False,
            strategy="auto", tier_filter=frozenset({"tier_4_revision"}), with_correction_notices=True,
            with_prior_year_revisions=True, is_dry_run=True, lim=0, output_root=out, checkpoint_root=ckpt,
            revision_provider=None, allow_live_rev_provider=False, llm_config=None, base_dir=None,
        )
    assert dry_wl["prepass"].summary["dry_run_preview"] is True
    assert dry_wl["prepass"].summary["pending_full_revisions"] == 1
    assert dry_wl["prepass"].summary["pending_standalone_notices"] == 1


def test_round2_audit_regressions_r2_a1_a2_a3(tmp_path):
    """Round 2 audit regressions: R2-A1 (skipped_by_tier counts), R2-A2 (no prior-FY double count), R2-A3 (lazy R0)."""
    from research.company_profile.batch_auto_orchestrator import run_revisions_only_multi_fy

    db_dir = tmp_path / "db"
    out = tmp_path / "out"
    ckpt = tmp_path / "ckpt"
    pdf = tmp_path / "rep.pdf"
    pdf.write_bytes(b"%PDF-1.4\n")
    rows = [
        ("a1", "600701.SH", 2025, "2025-12-31", "n1", "t1", "v1", "h1", "cninfo", "s1", "2026-04-20T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
        ("a2", "600702.SH", 2025, "2025-12-31", "n2", "t2", "v2", "h2", "cninfo", "s2", "2026-04-20T00:00:00+00:00", "annual_report", "original", 1, "current", "local_valid", "production"),
    ]
    _, rdb = _init_db(db_dir, rows=rows)
    with sqlite3.connect(str(rdb)) as conn:
        for h in ("h1", "h2"):
            conn.execute("INSERT INTO official_document_blobs VALUES (?,?,100,'valid','valid_pdf','2026-04-20')", (h, str(pdf)))
        conn.commit()
    _persist_reviewed_record(out, work_id="w-r2-701", code="600701.SH", fy=2025, doc_ver="h1-old")

    # R2-A1: skipped_by_tier adjusts target_count & does NOT inflate mode_counts.
    async def _skip_exec(cand: BatchCandidate, _out: Path, _ckpt: Path):
        if cand.instrument_id == "600702.SH":
            return CompanyBatchOutcome(
                instrument_id=cand.instrument_id, name=cand.name, outcome="skipped_by_tier",
                elapsed_seconds=0.0, fiscal_year=cand.fiscal_year, update_mode="F2", change_tier="tier_3_regime_reset",
            )
        return CompanyBatchOutcome(
            instrument_id=cand.instrument_id, name=cand.name, outcome="succeeded",
            elapsed_seconds=0.01, review_status="completed", fiscal_year=cand.fiscal_year, update_mode="initial",
        )

    res_a1 = asyncio.run(
        run_company_profile_annual_batch(
            fiscal_year=2025, update_strategy="auto", launch_stagger_seconds=0.0, skip_existing=False,
            output_root=out, checkpoint_root=ckpt, db_dir=db_dir,
            company_executor=_skip_exec, notify_on_complete=False,
        )
    )
    assert res_a1["completed"] == res_a1["target_count"] == 1
    assert res_a1["succeeded"] == 1
    assert "F2" not in res_a1["mode_counts"]
    assert res_a1["mode_counts"] == {"initial": 1}

    # R2-A2: include_prior_year_revisions=True with [2025, 2026] invokes discovery ONCE for max_fy=2026.
    seen_fys: list[int] = []
    with patch(
        "research.company_profile.revision_executor.discover_and_run_revisions_batch",
        side_effect=lambda **kw: (seen_fys.append(kw["fiscal_year"]) or {
            "pending_full_revision_count": 1, "pending_standalone_notice_count": 0, "skipped_current": 0,
            "executed_r0_count": 1, "executed_r1_count": 0, "escalated_f1_count": 0,
        }),
    ):
        r2_sum = run_revisions_only_multi_fy(
            target_fys=[2025, 2026], db_dir=db_dir, output_root=out, checkpoint_root=ckpt,
            instrument_ids=(), include_correction_notices=True, include_prior_year_revisions=True,
            dry_run=True,
        )
    assert seen_fys == [2026]
    assert r2_sum["pending_full_revision_count"] == 1

    # R2-A2 + R2-A3: live R0 revision passes exchanges & max_items AND never calls _ensure_live_llm_config.
    cfg_calls: list[int] = []
    disc_r0 = {
        "pending_full_revisions": [{
            "instrument_id": "600701.SH", "fiscal_year": 2025, "content_hash": "h1-r0",
            "predecessor_content_hash": "h1-old", "prior_pdf_path": str(pdf), "new_pdf_path": str(pdf),
            "published_at": "2026-06-01T00:00:00+00:00", "companion_notices": [],
            "skipped_intermediate_versions": [], "asset_decision_id": "d-r0", "is_retroactive_prior_year": False,
        }],
        "pending_standalone_notices": [], "skipped_current": 0,
    }
    fake_r0 = SimpleNamespace(status="completed", actual_mode="R0", llm_calls=0, evolution_id="evo-r0", reconciliation_status="completed")
    with (
        patch("research.company_profile.batch_auto_orchestrator._ensure_live_llm_config", side_effect=lambda *a: (cfg_calls.append(1) or object())),
        patch("research.company_profile.batch_auto_orchestrator.discover_pending_revisions", return_value=disc_r0),
        patch("research.company_profile.batch_auto_orchestrator._extract_pages_safe", return_value=list(PAGES)),
        patch("research.company_profile.batch_auto_orchestrator.run_same_year_revision", return_value=fake_r0),
    ):
        live_r0 = run_revisions_only_multi_fy(
            target_fys=[2025, 2026], db_dir=db_dir, output_root=out, checkpoint_root=ckpt,
            instrument_ids=(), include_correction_notices=False, include_prior_year_revisions=True,
            dry_run=False, exchanges=frozenset({"SH"}), max_items=1, allow_live_provider=True,
        )
    assert live_r0["executed_r0_count"] == 1
    assert cfg_calls == []  # Zero LLM config loads or LlmClient constructions for R0!


def test_audit_fix_1_a1_a2_a4_a5(tmp_path):
    """Audit-Fix-1 offline regressions: A1 wire schema, A2 S4b auth + runner reuse, A4 notify gate, A5 summaries."""
    import asyncio as _asyncio

    from research.company_profile.batch_auto_orchestrator import (
        BatchRunFileLock,
        RevisionAndReconcileProvider,
        _RevisionPatchModel,
        format_orchestration_summary_lines,
        run_auto_revision_prepass,
        run_revisions_only_multi_fy,
    )
    from research.company_profile.batch_runner import format_batch_progress_message
    from research.company_profile.gateway_provider import CommonGatewaySemanticProvider
    from research.company_profile.workpaper import WorkpaperRepairResponse

    # A1: non-WorkpaperRepairResponse keeps its own JSON schema; WorkpaperRepairResponse still uses wire schema.
    captured_schemas: list[dict[str, Any]] = []
    fake_rep = SimpleNamespace(
        instrument_id="300068.SZ",
        report_period="2025-12-31",
        document_version="doc-ver-a1",
        document_type="annual_report_correction",
        published_at="2026-06-01T00:00:00+00:00",
        model_dump=lambda **kw: {"instrument_id": "300068.SZ", "document_version": "doc-ver-a1"},
    )
    gw = CommonGatewaySemanticProvider(
        client=SimpleNamespace(config=None),
        profile="fake-prof",
        max_output_tokens=1024,
        timeout_seconds=10.0,
    )
    gw.offline_only = True  # type: ignore[attr-defined]
    gw._execute_workpaper = lambda **kw: (captured_schemas.append(dict(kw["model_schema"])) or {"response_payload": {}})  # type: ignore[method-assign]
    gw.workpaper_request(
        request_id="req-a1-patch",
        purpose="repair_profile_workpaper",
        report=fake_rep,
        payload={"instrument_id": "300068.SZ"},
        instructions="patch",
        response_model=_RevisionPatchModel,
        max_output_tokens=1024,
        timeout_seconds=10.0,
    )
    gw.workpaper_request(
        request_id="req-a1-phase1",
        purpose="repair_profile_workpaper",
        report=fake_rep,
        payload={"instrument_id": "300068.SZ"},
        instructions="repair",
        response_model=WorkpaperRepairResponse,
        max_output_tokens=1024,
        timeout_seconds=10.0,
    )
    patch_props = captured_schemas[0].get("properties", {})
    phase1_props = captured_schemas[1].get("properties", {})
    assert "new_evidence" in patch_props and "updated_facts" in patch_props
    assert "repaired_facts" not in patch_props
    assert "repaired_facts" in phase1_props

    # A2a: S4b constructs RevisionAndReconcileProvider with root.report.document_version (NOT notice content_hash).
    class _FakeClient:
        def __init__(self) -> None:
            self.config = SimpleNamespace(profiles={}, routes={}, is_logical_profile_enabled=lambda _p: False)
            self.closed = 0

        async def close(self) -> None:
            self.closed += 1

    out = tmp_path / "out"
    ckpt = tmp_path / "ckpt"
    db_dir = tmp_path / "db"
    pdf = tmp_path / "n.pdf"
    pdf.write_bytes(b"%PDF-1.4\n")
    _init_db(db_dir, rows=[])
    _persist_reviewed_record(out, work_id="w-a2a", code="300285.SZ", fy=2025, doc_ver="root-doc-hash-2025")
    seen_s4b_auth: list[str] = []

    class _SpyProv:
        def __init__(self, _cfg: Any, **kw: Any) -> None:
            seen_s4b_auth.append(str(kw.get("document_version") or ""))

        def repair(self, payload: dict[str, Any]) -> dict[str, Any]:
            return {"new_evidence": [], "updated_facts": [], "added_facts": [], "withdraw_fact_ids": []}

        def verify(self, payload: dict[str, Any]) -> dict[str, Any]:
            return {"accepted_fact_ids": []}

        def usage_snapshot(self) -> dict[str, Any]:
            return {}

        def close(self) -> None:
            return None

    disc_s4b = {
        "pending_full_revisions": [],
        "pending_standalone_notices": [{
            "instrument_id": "300285.SZ",
            "fiscal_year": 2025,
            "announcement_id": "ann-s4b-1",
            "content_hash": "notice-hash-different-999",
            "published_at": "2026-07-01T00:00:00+00:00",
            "title": "关于2025年年度报告更正公告",
            "notice_pdf_path": str(pdf),
            "primary_pdf_path": str(pdf),
        }],
        "skipped_current": 3,
    }
    fake_s4b_res = SimpleNamespace(status="completed", actual_mode="R1", llm_calls=2, evolution_id="e-s4b", reconciliation_status="completed")
    with (
        patch("research.company_profile.batch_auto_orchestrator.discover_pending_revisions", return_value=disc_s4b),
        patch("research.company_profile.batch_auto_orchestrator.screen_correction_notice_impact", return_value={"disposition": "impact_confirmed"}),
        patch("research.company_profile.batch_auto_orchestrator._extract_pages_safe", return_value=list(PAGES)),
        patch("research.company_profile.batch_auto_orchestrator._ensure_live_llm_config", return_value=object()),
        patch("research.company_profile.batch_auto_orchestrator.RevisionAndReconcileProvider", _SpyProv),
        patch("research.company_profile.batch_auto_orchestrator.execute_s4b_correction_addendum", return_value=fake_s4b_res),
    ):
        pre_s4b = run_auto_revision_prepass(
            target_fiscal_years=[2025], db_dir=db_dir, output_root=out, checkpoint_root=ckpt,
            instrument_ids=(), include_correction_notices=True, include_prior_year_revisions=False,
            allow_live_provider=True,
        )
    assert seen_s4b_auth == ["root-doc-hash-2025"]
    assert pre_s4b.summary["s4b_completed"] == 1
    assert pre_s4b.summary["skipped_current"] == 3

    # A2b + A2c: RevisionAndReconcileProvider reuses one persistent Runner across repair()+verify() and closes cleanly.
    fake_client = _FakeClient()
    seen_req_ids: list[str] = []
    seen_loops: list[int] = []

    class _LoopSpyGw:
        def __init__(self, *, client: Any, runner: Any, execution_authorization: dict[str, Any], **_kw: Any) -> None:
            self._runner = runner
            assert isinstance(runner, _asyncio.Runner)
            assert execution_authorization["document_version"] == "abcdef1234567890"

        def workpaper_request(self, **kw: Any) -> dict[str, Any]:
            seen_req_ids.append(kw["request_id"])

            async def _get_loop_id() -> int:
                return id(_asyncio.get_running_loop())

            seen_loops.append(self._runner.run(_get_loop_id()))
            return {"response_payload": {"accepted_fact_ids": []}}

    with (
        patch("research.company_profile.task_entry._build_task_llm_client", return_value=fake_client),
        patch("research.company_profile.gateway_provider.CommonGatewaySemanticProvider", _LoopSpyGw),
    ):
        rev_prov = RevisionAndReconcileProvider(
            object(), mode="R1", report=fake_rep, document_version="abcdef1234567890",
            ledger_path=ckpt / "a2_budget.json",
        )
        rev_prov.repair({"instrument_id": "300068.SZ", "announcement_id": "ann-01"})
        rev_prov.verify({"instrument_id": "300068.SZ", "announcement_id": "ann-01"})
        rev_prov.close()
        rev_prov.close()  # idempotent
    assert len(seen_loops) == 2 and seen_loops[0] == seen_loops[1]
    assert fake_client.closed == 1
    assert "abcdef123456" in seen_req_ids[0] and "ann-01" in seen_req_ids[0]

    # A4: skipped_already_running respects notify_on_complete=False vs True.
    lock = BatchRunFileLock(out)
    ok, _ = lock.acquire(run_id="holder-1", fiscal_years=[2025])
    assert ok is True
    try:
        cb_false: list[str] = []
        r_false = asyncio.run(
            run_company_profile_annual_batch(
                fiscal_year=2025, output_root=out, checkpoint_root=ckpt, db_dir=db_dir,
                notify_on_complete=False, progress_callback=lambda msg: cb_false.append(msg),
            )
        )
        assert r_false["status"] == "skipped_already_running"
        assert cb_false == []

        cb_true: list[str] = []
        r_true = asyncio.run(
            run_company_profile_annual_batch(
                fiscal_year=2025, output_root=out, checkpoint_root=ckpt, db_dir=db_dir,
                notify_on_complete=True, progress_callback=lambda msg: cb_true.append(msg),
            )
        )
        assert r_true["status"] == "skipped_already_running"
        assert len(cb_true) == 1
    finally:
        lock.release()

    # A5: Telegram formatter renders revisions_summary (dry-run & live with skipped_current) and reconciliation_summary.
    dry_lines = format_orchestration_summary_lines({
        "revisions_summary": {"dry_run": True, "pending_full_revision_count": 2, "pending_standalone_notice_count": 1, "skipped_current": 5},
        "reconciliation_summary": {"candidate_count": 4, "reconciled_count": 2, "skipped_up_to_date": 2, "failed_count": 0},
    })
    assert any("修订扫描(预演)" in ln and "`2`" in ln and "`5`" in ln for ln in dry_lines)
    assert any("跨期对账:" in ln and "`4`" in ln for ln in dry_lines)

    live_msg = format_batch_progress_message({
        "run_id": "run-a5",
        "fiscal_year": 2025,
        "phase": "completed",
        "status": "success",
        "completed": 0,
        "target_count": 0,
        "revisions_summary": {
            "dry_run": False, "pending_full_revision_count": 2, "executed_r0_count": 1,
            "executed_r1_count": 1, "escalated_f1_count": 0, "skipped_current": 7,
            "summary": {"s4b_completed": 1},
        },
    })
    assert "修订执行:" in live_msg and "S4b `1`" in live_msg and "已最新 `7`" in live_msg

    # Verify live run_revisions_only_multi_fy propagates skipped_current instead of hardcoded 0.
    with patch("research.company_profile.batch_auto_orchestrator.run_auto_revision_prepass", return_value=pre_s4b):
        rev_live = run_revisions_only_multi_fy(
            target_fys=[2025], db_dir=db_dir, output_root=out, checkpoint_root=ckpt,
            instrument_ids=(), include_correction_notices=True, include_prior_year_revisions=False,
            dry_run=False, allow_live_provider=True,
        )
    assert rev_live["skipped_current"] == 3


def test_audit_fix_2_r2_a5_auto_prepass_summary_lines():
    """Audit-Fix-2 R2-A5: auto_revisions_summary renders dry-run preview and hides skipped_by_change_tiers."""
    from research.company_profile.batch_auto_orchestrator import format_orchestration_summary_lines

    preview_lines = format_orchestration_summary_lines({
        "auto_revisions_summary": {
            "dry_run_preview": True,
            "pending_full_revisions": 2,
            "pending_standalone_notices": 1,
        }
    })
    assert preview_lines == ["S4预通道(预演): 待修全文 `2` | 独立更正 `1`"]

    skipped_lines = format_orchestration_summary_lines({
        "auto_revisions_summary": {"skipped_by_change_tiers": True}
    })
    assert skipped_lines == []

    live_lines = format_orchestration_summary_lines({
        "auto_revisions_summary": {"completed_r0": 1, "completed_r1": 2, "s4b_completed": 1, "escalated_f1": 0}
    })
    assert live_lines == ["S4预通道: R0 `1` | R1 `2` | S4b `1` | 升F1 `0`"]
