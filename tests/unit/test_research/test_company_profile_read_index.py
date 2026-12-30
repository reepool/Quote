"""Unit, resilience, API, and semantic-equivalence tests for SQLite read indexing."""

from __future__ import annotations

import copy
import hashlib
import json
import logging
import os
import sqlite3
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from api.company_profile_routes import (
    _annual_profile_reader_for_root,
    annual_profile_reader,
    router,
)
from research.company_profile import reads
from research.company_profile.reads import (
    READ_INDEX_FILENAME,
    READ_INDEX_SCHEMA_VERSION,
    CompanyProfileReadService,
    _CompanyProfileReadIndex,
)
from research.company_profile.runtime import (
    CompanyProfileResearchWriter,
    CompanyProfileRuntimeRecord,
    CompanyProfileRuntimeRecordV3,
    CompanyProfileStageRuntime,
)
from research.company_profile.workpaper import CompanyProfileWorkpaper
from research.company_profile.workpaper_delivery import bind_workpaper_use_review
from research.company_profile.workpaper_llm import workpaper_processing_identity
from research.company_profile.workpaper_review import workpaper_hash
from tests.unit.test_research.test_company_profile_read_call_snapshot import (
    CountingAdapter,
)
from tests.unit.test_research.test_company_profile_workpaper import (
    PAGES,
    _Provider,
    _report,
)
from tests.unit.test_research.test_company_profile_workpaper_delivery import (
    model_review,
    use_review,
)


def _make_base_record(
    writer: CompanyProfileResearchWriter,
    *,
    work_id: str,
    instrument_id: str,
    report_period: str = "2025-12-31",
    document_version: str | None = None,
    review_status: str | None = None,
) -> CompanyProfileRuntimeRecordV3:
    runtime = CompanyProfileStageRuntime(writer=writer, provider=_Provider())
    report = _report().model_copy(
        update={
            "instrument_id": instrument_id,
            "report_period": report_period,
            "document_version": document_version or f"doc-{instrument_id}-{report_period}",
        }
    )
    item = {
        "work_id": work_id,
        "report": report,
        "pages": PAGES,
        "processing_identity": workpaper_processing_identity(real=False),
    }
    for stage in ("acquire", "parse", "semantic", "verify", "publish"):
        assert runtime.run_stage(stage, item)["status"] == "success"
    record = CompanyProfileRuntimeRecordV3.model_validate_json(
        writer.latest_path().read_bytes()
    )
    if review_status is not None:
        paper = model_review(record.workpaper, status=review_status)
        record = record.model_copy(update={"workpaper": paper})
        writer.persist(record)
    return record


def _add_enrichment(
    writer: CompanyProfileResearchWriter,
    base: CompanyProfileRuntimeRecordV3,
    *,
    work_id: str,
    request_id: str,
    orphan: bool = False,
) -> CompanyProfileRuntimeRecordV3:
    raw = base.workpaper.model_dump(mode="json")
    fact = copy.deepcopy(raw["elements"]["business_structure"]["facts"][0])
    fact["fact_id"] = f"supp-{work_id}"
    for element in raw["elements"].values():
        element.update(status="unclear", facts=[], limitations=["本次非目标未读。"])
    raw["elements"]["products_services"] = {
        "status": "observed",
        "facts": [fact],
        "limitations": [],
    }
    raw.pop("use_review", None)
    raw.pop("quality_review", None)
    paper = CompanyProfileWorkpaper.model_validate(raw)
    identity = base.execution.input_identity
    assert identity is not None
    plan = {
        "schema_version": "company_profile_enrichment.v1",
        "request_id": request_id,
        "base_work_id": base.work_id,
        "base_workpaper_sha256": "0" * 64 if orphan else workpaper_hash(base.workpaper),
        "report": base.report.model_dump(mode="json"),
        "targets": [{"element": "products_services", "question": "产品和服务有哪些？"}],
    }
    base_proc = {
        k: v
        for k, v in identity.processing_identity.items()
        if k not in {"workpaper_review_recovery", "independent_research_release"}
    }
    record = base.model_copy(
        update={
            "work_id": work_id,
            "workpaper": paper,
            "execution": base.execution.model_copy(
                update={
                    "input_identity": identity.model_copy(
                        update={
                            "processing_identity": {
                                **base_proc,
                                "workpaper_enrichment": plan,
                            }
                        }
                    )
                }
            ),
        }
    )
    writer.persist(record)
    return record


def _add_review_recovery(
    writer: CompanyProfileResearchWriter,
    base: CompanyProfileRuntimeRecordV3,
    *,
    work_id: str,
    request_id: str,
    review_status: str = "completed",
    independent_release: bool = False,
    previous_root: CompanyProfileRuntimeRecordV3 | None = None,
    previous_reading: CompanyProfileRuntimeRecordV3 | None = None,
) -> CompanyProfileRuntimeRecordV3:
    paper = model_review(base.workpaper, status=review_status)
    if independent_release:
        paper = bind_workpaper_use_review(
            paper, use_review(paper, {"revenue": "source_checked"})
        )
    identity = base.execution.input_identity
    assert identity is not None
    recovery_link = {
        "request_id": request_id,
        "base_work_id": base.work_id,
        "base_workpaper_sha256": workpaper_hash(base.workpaper),
        "report": base.report.model_dump(mode="json"),
        "plan_sha256": "a" * 64,
    }
    proc_id = {
        **identity.processing_identity,
        "workpaper_review_recovery": recovery_link,
    }
    if independent_release:
        root_ref = previous_root or base
        reading_ref = previous_reading or base
        proc_id["independent_research_release"] = {
            "release_id": f"rel-{work_id}",
            "previous_root_work_id": root_ref.work_id,
            "previous_root_workpaper_sha256": workpaper_hash(root_ref.workpaper),
            "previous_reading_work_id": reading_ref.work_id,
            "previous_reading_workpaper_sha256": workpaper_hash(reading_ref.workpaper),
        }
    record = base.model_copy(
        update={
            "work_id": work_id,
            "workpaper": paper,
            "execution": base.execution.model_copy(
                update={
                    "input_identity": identity.model_copy(
                        update={"processing_identity": proc_id}
                    )
                }
            ),
        }
    )
    writer.persist(record)
    return record


def _build_multi_company_corpus(root: Path):
    output_root = root / "output"
    writer = CompanyProfileResearchWriter(output_root)
    r_sh_base = _make_base_record(
        writer,
        work_id="w-600000-base",
        instrument_id="600000.SH",
        report_period="2025-12-31",
        review_status=None,
    )
    r_sh_rev = _add_review_recovery(
        writer,
        r_sh_base,
        work_id="w-600000-rev",
        request_id="rev-600000",
        review_status="completed",
    )
    r_sh_supp = _add_enrichment(
        writer,
        r_sh_rev,
        work_id="w-600000-supp",
        request_id="supp-600000",
    )
    _add_enrichment(
        writer,
        r_sh_base,
        work_id="w-600000-orphan",
        request_id="orphan-600000",
        orphan=True,
    )
    r_sz = _make_base_record(
        writer,
        work_id="w-000001-base",
        instrument_id="000001.SZ",
        report_period="2025-12-31",
        review_status="completed_with_open_findings",
    )
    r_bj = _make_base_record(
        writer,
        work_id="w-830001-base",
        instrument_id="830001.BJ",
        report_period="2024-12-31",
        review_status="incomplete",
    )
    r_unrev = _make_base_record(
        writer,
        work_id="w-600001-base",
        instrument_id="600001.SH",
        report_period="2025-12-31",
        review_status=None,
    )
    return output_root, writer, {
        "sh_base": r_sh_base,
        "sh_rev": r_sh_rev,
        "sh_supp": r_sh_supp,
        "sz": r_sz,
        "bj": r_bj,
        "unrev": r_unrev,
    }


def test_incremental_sync_zero_reads_steady_state_and_inode_change(tmp_path, monkeypatch):
    output_root, writer, records = _build_multi_company_corpus(tmp_path)
    before_hashes = {
        p: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in writer.output_root.glob("*.json")
    }
    reader = CompanyProfileReadService(output_root)
    stats = reader.ensure_index()
    db_path = output_root / READ_INDEX_FILENAME
    assert db_path.is_file()
    assert stats["synced"] is True
    assert stats["schema_version"] == READ_INDEX_SCHEMA_VERSION
    assert stats["total_files"] == 7
    assert stats["valid_header_files"] == 7
    assert stats["unique_instruments"] == 4
    assert stats["reviewed_instruments"] == 2

    # Verify WAL mode and rich indexed metadata.
    with sqlite3.connect(str(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        row = conn.execute(
            "SELECT * FROM record_files WHERE filename = 'w-600000-rev.json'"
        ).fetchone()
        assert row["instrument_id"] == "600000.SH"
        assert row["exchange"] == "SH"
        assert row["fiscal_year"] == 2025
        assert row["review_status"] == "completed"
        assert row["is_review_recovery"] == 1
        assert row["is_enrichment"] == 0
        assert row["fact_count"] >= 2
        assert row["metric_count"] >= 1
        assert row["non_null_metric_count"] >= 1

    # Steady-state sync must open ZERO JSON files.
    observed_reads: list[Path] = []
    real_read_bytes = Path.read_bytes

    def spy_read_bytes(self: Path) -> bytes:
        if self.suffix == ".json":
            observed_reads.append(self)
        return real_read_bytes(self)

    monkeypatch.setattr(Path, "read_bytes", spy_read_bytes)

    idx_all = reader.research_profile_index()
    idx_filtered = reader.research_profile_index(
        exchange="SH", review_status="completed", latest_only=True, limit=2, offset=0
    )
    reviewed_versions = reader.find_reviewed_document_versions()
    assert observed_reads == []
    assert idx_all["total"] == 7
    assert idx_filtered["total"] == 1
    assert reviewed_versions == {
        "600000.SH": {records["sh_rev"].report.document_version},
        "000001.SZ": {records["sz"].report.document_version},
    }

    # Add 1 file directly (bypassing writer hook): incremental sync reads ONLY that 1 file.
    extra = records["unrev"].model_copy(
        update={
            "work_id": "w-600002-new",
            "report": records["unrev"].report.model_copy(update={"instrument_id": "600002.SH"}),
            "workpaper": records["unrev"].workpaper.model_copy(
                update={
                    "report": records["unrev"].report.model_copy(
                        update={"instrument_id": "600002.SH"}
                    )
                }
            ),
        }
    )
    new_path = writer.output_root / "w-600002-new.json"
    new_path.write_text(extra.model_dump_json(indent=2), encoding="utf-8")
    assert reader.research_profile_index()["total"] == 8
    assert observed_reads == [new_path]

    # Equal-size, equal-mtime atomic replacement changes st_ino -> re-reads ONLY that file.
    observed_reads.clear()
    target_path = writer.output_root / "w-600002-new.json"
    st_before = target_path.stat()
    raw_bytes = real_read_bytes(target_path)
    assert b"w-600002-new" in raw_bytes
    replacement = target_path.with_suffix(".rep")
    replacement.write_bytes(raw_bytes.replace(b"w-600002-new", b"w-600002-alt"))
    os.utime(replacement, ns=(st_before.st_atime_ns, st_before.st_mtime_ns))
    replacement.replace(target_path)
    assert target_path.stat().st_size == st_before.st_size
    assert target_path.stat().st_mtime_ns == st_before.st_mtime_ns
    refreshed = reader.research_profile_index(instrument_id="600002.SH")
    assert observed_reads == [target_path]
    assert refreshed["profiles"][0]["work_id"] == "w-600002-alt"

    # Delete 1 file: sync removes row without reading any JSON files.
    observed_reads.clear()
    target_path.unlink()
    assert reader.research_profile_index()["total"] == 7
    assert observed_reads == []

    # Original V3 JSON source files are never mutated.
    assert before_hashes == {
        p: hashlib.sha256(real_read_bytes(p)).hexdigest()
        for p in writer.output_root.glob("*.json")
    }


def test_cold_build_parallel_threshold_over_100_files(tmp_path, monkeypatch):
    output_root = tmp_path / "output"
    ns = output_root / "company_profile_common_core.v1"
    ns.mkdir(parents=True)
    for i in range(115):
        inst = f"60{i:04d}.SH"
        payload = {
            "schema_version": "company_profile_common_core_runtime.v3",
            "storage_namespace": "company_profile_common_core.v1",
            "work_id": f"w-{i:04d}",
            "report": {
                "instrument_id": inst,
                "report_period": "2025-12-31",
                "document_type": "annual_report",
                "document_version": f"ver-{i:04d}",
            },
            "workpaper": {
                "elements": {"business_structure": {"facts": [{"metrics": [{"value": 1.0}]}]}},
                "quality_review": {"status": "completed" if i % 2 == 0 else "incomplete"},
            },
            "execution": {"input_identity": {"processing_identity": {}}},
        }
        (ns / f"w-{i:04d}.json").write_text(json.dumps(payload), encoding="utf-8")

    reader = CompanyProfileReadService(output_root)
    stats = reader.ensure_index()
    assert stats["total_files"] == 115
    assert stats["valid_header_files"] == 115
    assert stats["unique_instruments"] == 115
    assert stats["reviewed_instruments"] == 58

    observed: list[Path] = []
    real_read_bytes = Path.read_bytes
    monkeypatch.setattr(
        Path,
        "read_bytes",
        lambda self: (observed.append(self), real_read_bytes(self))[1],
    )
    page = reader.research_profile_index(limit=10, offset=20)
    assert observed == []
    assert page["total"] == 115
    assert page["returned"] == 10
    assert page["limit"] == 10
    assert page["offset"] == 20
    assert [p["work_id"] for p in page["profiles"]] == [f"w-{i:04d}" for i in range(20, 30)]


def test_self_healing_rebuild_on_corruption_and_schema_mismatch(tmp_path):
    output_root, _, _ = _build_multi_company_corpus(tmp_path)
    reader = CompanyProfileReadService(output_root)
    expected_profile = reader.research_profile("600000.SH")
    expected_index = reader.research_profile_index()
    db_path = output_root / READ_INDEX_FILENAME
    assert db_path.is_file()

    # 1. Corrupt DB bytes completely.
    db_path.write_bytes(b"corrupted-not-a-sqlite-database" * 32)
    assert reader.research_profile("600000.SH") == expected_profile
    assert reader.research_profile_index() == expected_index
    with sqlite3.connect(str(db_path)) as conn:
        assert conn.execute(
            "SELECT value FROM meta WHERE key = 'schema_version'"
        ).fetchone()[0] == READ_INDEX_SCHEMA_VERSION

    # 2. Obsolete schema_version triggers atomic rebuild.
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute("UPDATE meta SET value = '0' WHERE key = 'schema_version'")
        conn.execute("DELETE FROM record_files")
        conn.commit()
    assert reader.research_profile_index() == expected_index
    with sqlite3.connect(str(db_path)) as conn:
        assert conn.execute(
            "SELECT value FROM meta WHERE key = 'schema_version'"
        ).fetchone()[0] == READ_INDEX_SCHEMA_VERSION
        assert conn.execute("SELECT COUNT(*) FROM record_files").fetchone()[0] == 7


def test_readonly_output_root_graceful_fallback(tmp_path, caplog):
    output_root, _, _ = _build_multi_company_corpus(tmp_path)
    # Build expected results via direct snapshot before making directory read-only.
    baseline_reader = CompanyProfileReadService(output_root)
    expected_profile = baseline_reader.research_profile("600000.SH")
    expected_batch = baseline_reader.research_profiles(["600000.SH", "000001.SZ"])
    expected_index = baseline_reader.research_profile_index(
        exchange="SH", latest_only=True, limit=1, offset=0
    )
    expected_versions = baseline_reader.find_reviewed_document_versions()
    # Remove index so read-only fallback is forced on cold start.
    for p in output_root.glob(f"{READ_INDEX_FILENAME}*"):
        p.unlink()

    os.chmod(output_root, 0o555)
    try:
        ro_reader = CompanyProfileReadService(output_root)
        with caplog.at_level(logging.WARNING):
            assert ro_reader.research_profile("600000.SH") == expected_profile
            assert ro_reader.research_profiles(["600000.SH", "000001.SZ"]) == expected_batch
            assert (
                ro_reader.research_profile_index(
                    exchange="SH", latest_only=True, limit=1, offset=0
                )
                == expected_index
            )
            assert ro_reader.find_reviewed_document_versions() == expected_versions
        assert not (output_root / READ_INDEX_FILENAME).exists()
        assert any("falling back" in rec.message for rec in caplog.records)
    finally:
        os.chmod(output_root, 0o755)


def test_targeted_reads_never_open_or_validate_unrelated_companies(tmp_path, monkeypatch):
    output_root, writer, records = _build_multi_company_corpus(tmp_path)
    reader = CompanyProfileReadService(output_root)
    reader.ensure_index()

    observed_files: list[str] = []
    real_read_bytes = Path.read_bytes

    def spy_read_bytes(self: Path) -> bytes:
        if self.suffix == ".json" and self.parent.resolve() == writer.output_root.resolve():
            observed_files.append(self.name)
        return real_read_bytes(self)

    counter = CountingAdapter(reads._RUNTIME_ADAPTER)
    monkeypatch.setattr(Path, "read_bytes", spy_read_bytes)
    monkeypatch.setattr(reads, "_RUNTIME_ADAPTER", counter)

    # Single-stock detail read opens ONLY 000001.SZ's file.
    profile_sz = reader.research_profile("000001.SZ")
    assert profile_sz["instrument_id"] == "000001.SZ"
    assert observed_files == ["w-000001-base.json"]
    assert len(counter.calls) == 1

    # Batch read opens ONLY requested instruments (000001.SZ + 830001.BJ), skips 600000.SH & 600001.SH.
    observed_files.clear()
    counter.calls.clear()
    batch = reader.research_profiles(["000001.SZ", "830001.BJ", "999999.SH"])
    assert batch["state"] == "partial"
    assert batch["missing_instrument_ids"] == ["999999.SH"]
    assert set(observed_files) == {"w-000001-base.json", "w-830001-base.json"}
    assert len(counter.calls) == 1  # 000001.SZ hit cache, only 830001.BJ newly validated

    # Scoped query, export, work_id lookup, plan_enrichment, plan_review_recovery stay scoped.
    observed_files.clear()
    queried = reader.query(["830001.BJ"])
    assert queried["delivered"] == 1
    assert observed_files == ["w-830001-base.json"]

    observed_files.clear()
    exported = reader.export(["830001.BJ"], tmp_path / "export_bj")
    assert exported["state"] == "completed"
    assert set(observed_files) == {"w-830001-base.json"}

    observed_files.clear()
    by_work = reader.query(work_id=records["sh_rev"].work_id)
    assert by_work["delivered"] == 1
    assert all(name.startswith("w-600000-") for name in observed_files)

    observed_files.clear()
    plan = reader.plan_enrichment(
        "000001.SZ",
        request_id="enrich-sz",
        targets=[{"element": "products_services", "question": "产品？"}],
    )
    assert plan["state"] == "planned"
    assert observed_files == ["w-000001-base.json"]

    observed_files.clear()
    rev_plan = reader.plan_review_recovery("830001.BJ", request_id="recover-bj")
    assert rev_plan["instrument_id"] == "830001.BJ"
    assert observed_files == ["w-830001-base.json"]


def test_exact_semantic_equivalence_across_lineage_release_and_malformed_files(tmp_path):
    output_root, writer, records = _build_multi_company_corpus(tmp_path)
    # Add an independent_research_release linked successor on 600001.SH (separate parent < old work_id).
    r_unrev_old = records["unrev"]
    r_unrev_parent = r_unrev_old.model_copy(update={"work_id": "a-600001-parent"})
    writer.persist(r_unrev_parent)
    r_unrev_release = _add_review_recovery(
        writer,
        r_unrev_parent,
        work_id="a-600001-release",
        request_id="release-600001",
        review_status="completed",
        independent_release=True,
        previous_root=r_unrev_old,
        previous_reading=r_unrev_old,
    )
    r_sh_base = records["sh_base"]
    # Add legacy V1 record, corrupt JSON, non-dict JSON, and schema-invalid V3 for 600000.SH.
    legacy = CompanyProfileRuntimeRecord.model_validate(
        {
            **r_sh_base.model_dump(exclude={"schema_version", "workpaper", "workpaper_receipts"}),
            "work_id": "w-600002-legacy",
            "report": r_sh_base.report.model_copy(update={"instrument_id": "600002.SH"}),
        }
    )
    writer.persist(legacy)
    (writer.output_root / "z-corrupt.json").write_text("{not valid json", encoding="utf-8")
    (writer.output_root / "z-array.json").write_text("[1, 2, 3]", encoding="utf-8")
    bad_v3 = json.loads((writer.output_root / "w-600000-base.json").read_text(encoding="utf-8"))
    bad_v3["work_id"] = "w-600000-bad-quote"
    for ev in bad_v3["workpaper"]["evidence"]:
        ev["quote"] = "不匹配任何数字的错误引文"
    (writer.output_root / "w-600000-bad-quote.json").write_text(
        json.dumps(bad_v3, ensure_ascii=False), encoding="utf-8"
    )

    reader = CompanyProfileReadService(output_root)
    full_records, _ = reader._validated_snapshot()

    # Verify exact equality against full_records snapshot for every scoped method.
    for inst in ("600000.SH", "000001.SZ", "830001.BJ", "600001.SH"):
        assert reader.research_profile(inst) == reader._research_profile(
            inst, records=full_records
        )
        assert reader.query([inst]) == reader._query([inst], records=full_records)
    assert reader.query(["600002.SH"]) == reader._query(["600002.SH"], records=full_records)
    assert reader.query(work_id=r_unrev_release.work_id) == reader._query(
        (), work_id=r_unrev_release.work_id, records=full_records
    )
    assert reader._latest_by_instrument(work_id=r_unrev_release.work_id) == (
        reader._latest_by_instrument(work_id=r_unrev_release.work_id, records=full_records)
    )
    batch = reader.research_profiles(["600000.SH", "600001.SH", "000001.SZ", "600002.SH", "999999.SH"])
    assert batch["profiles"] == [
        reader._research_profile("600000.SH", records=full_records),
        reader._research_profile("600001.SH", records=full_records),
        reader._research_profile("000001.SZ", records=full_records),
    ]
    assert batch["missing_instrument_ids"] == ["600002.SH", "999999.SH"]
    # Verify full lineage on 600000.SH (base -> review recovery -> enrichment, orphan excluded).
    assert [r["work_id"] for r in batch["profiles"][0]["readings"]] == [
        "w-600000-base",
        "w-600000-rev",
        "w-600000-supp",
    ]
    # Independent release became the resolved root for 600001.SH.
    assert batch["profiles"][1]["base_work_id"] == r_unrev_release.work_id


@pytest.mark.parametrize("use_index", [True, False])
def test_latest_reads_prefer_effective_pdf_within_report_period(tmp_path, monkeypatch, use_index):
    data = tmp_path / "data"
    data.mkdir()
    output_root = data / "research" / "profiles" if use_index else tmp_path / "profiles"
    writer = CompanyProfileResearchWriter(output_root)
    stock = "600000.SH"
    full_hash = "a" * 64
    summary_hash = "f" * 64
    full = _make_base_record(
        writer, work_id="full", instrument_id=stock, document_version=full_hash,
    )
    _make_base_record(
        writer, work_id="summary", instrument_id=stock, document_version=summary_hash,
        review_status="completed",
    )
    other = "000001.SZ"
    _make_base_record(
        writer, work_id="older", instrument_id=other, report_period="2024-12-31",
        document_version=full_hash, review_status="completed",
    )
    _make_base_record(writer, work_id="newer", instrument_id=other)
    reader = CompanyProfileReadService(
        output_root, research_db=None if use_index else data / "research.db",
    )
    if not use_index:
        monkeypatch.setattr(_CompanyProfileReadIndex, "sync_with_details", lambda self: (False, ()))

    # A standalone corpus still follows the original order. The same reader must
    # observe changes to the effective source even when no JSON has changed.
    assert reader.research_profile(stock)["base_work_id"] == "summary"
    original = reader.research_profile_index(latest_only=True, instrument_id=stock)
    assert original["profiles"][0]["work_id"] == "summary"
    with sqlite3.connect(data / "research.db") as conn:
        conn.execute(
            """CREATE TABLE effective_annual_reports (
                instrument_id TEXT, report_period TEXT, content_hash TEXT,
                visibility_state TEXT, availability TEXT, document_family TEXT, is_full_report INT
            )"""
        )
        conn.executemany(
            "INSERT INTO effective_annual_reports VALUES (?, ?, ?, ?, ?, ?, ?)",
            [
                (stock, "2025-12-31", full_hash, "production", "local_valid", "annual_report", 1),
                (other, "2024-12-31", full_hash, "production", "local_valid", "annual_report", 1),
            ],
        )
    current = reader.research_profile_index(latest_only=True, instrument_id=stock)
    assert current["profiles"][0]["work_id"] == "full"
    with sqlite3.connect(data / "research.db") as conn:
        conn.execute("UPDATE effective_annual_reports SET visibility_state = 'shadow'")
    assert reader.research_profile(stock)["base_work_id"] == "summary"
    assert reader.research_profile_index(latest_only=True, instrument_id=stock) == original
    with sqlite3.connect(data / "research.db") as conn:
        conn.execute("UPDATE effective_annual_reports SET visibility_state = 'production'")
    _add_review_recovery(writer, full, work_id="full-reviewed", request_id="review")
    profile = reader.research_profile(stock)
    assert profile["base_work_id"] == "full"
    assert profile["latest_reading_work_id"] == "full-reviewed"
    batch = reader.research_profiles([stock, other])
    assert [p["base_work_id"] for p in batch["profiles"]] == ["full", "newer"]
    assert [p["work_id"] for p in reader.query([stock, other])["profiles"]] == ["full", "newer"]
    assert reader.query(work_id="summary")["profiles"][0]["work_id"] == "summary"
    assert reader.research_profile_index()["total"] == 5
    latest = reader.research_profile_index(latest_only=True)
    assert [p["work_id"] for p in latest["profiles"]] == ["full-reviewed", "newer"]
    page = reader.research_profile_index(latest_only=True, review_status="completed", limit=1)
    assert page["total"] == 1
    assert page["profiles"] == latest["profiles"][:1]


@pytest.mark.asyncio
async def test_catalog_index_filters_pagination_and_http_route(tmp_path, monkeypatch):
    output_root, _, _ = _build_multi_company_corpus(tmp_path)
    reader = CompanyProfileReadService(output_root)

    # Unfiltered call preserves exact legacy keys (no pagination keys added).
    legacy = reader.research_profile_index()
    assert set(legacy.keys()) == {
        "schema_version",
        "state",
        "total",
        "profiles",
        "coverage_assessment",
        "full_report_completeness",
        "research_only",
        "production_authorization",
    }
    assert legacy["total"] == 7
    assert [p["work_id"] for p in legacy["profiles"]] == sorted(
        p["work_id"] for p in legacy["profiles"]
    )

    # Filter combinations directly via service.
    latest_all = reader.research_profile_index(latest_only=True)
    assert latest_all["total"] == 4
    latest_by_inst = {p["instrument_id"]: p for p in latest_all["profiles"]}
    assert latest_by_inst["600000.SH"]["work_id"] == "w-600000-rev"
    assert latest_by_inst["600000.SH"]["review_status"] == "completed"
    assert latest_by_inst["000001.SZ"]["review_status"] == "completed_with_open_findings"
    assert latest_by_inst["830001.BJ"]["review_status"] == "incomplete"
    assert latest_by_inst["600001.SH"]["review_status"] is None

    assert reader.research_profile_index(exchange="SSE", latest_only=True)["total"] == 2
    assert reader.research_profile_index(exchange="SZSE")["total"] == 1
    assert reader.research_profile_index(exchange="BSE")["total"] == 1
    assert reader.research_profile_index(fiscal_year=2024)["total"] == 1
    assert reader.research_profile_index(review_status="not_reviewed", latest_only=True)["total"] == 1

    # Pagination preserves total before slice and adds returned/limit/offset.
    page = reader.research_profile_index(latest_only=True, limit=2, offset=1)
    assert page["total"] == 4
    assert page["returned"] == 2
    assert page["limit"] == 2
    assert page["offset"] == 1
    assert page["profiles"] == latest_all["profiles"][1:3]

    # HTTP route tests with cleanup hook verification.
    monkeypatch.setenv("QUOTE_COMPANY_PROFILE_RESEARCH_ROOT", str(output_root))
    _annual_profile_reader_for_root.cache_clear()
    released = {"count": 0}
    monkeypatch.setattr(
        "api.company_profile_routes.release_native_heap",
        lambda: released.__setitem__("count", released["count"] + 1),
    )
    app = FastAPI()
    app.include_router(router, prefix="/api/v1")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local-test"
    ) as client:
        r_default = await client.get("/api/v1/research/company/annual-profiles")
        assert r_default.status_code == 200
        assert r_default.json() == legacy

        r_norm = await client.get(
            "/api/v1/research/company/annual-profiles",
            params={"instrument_id": "600000.SSE", "latest_only": "true"},
        )
        assert r_norm.status_code == 200
        assert r_norm.json()["total"] == 1
        assert r_norm.json()["profiles"][0]["instrument_id"] == "600000.SH"

        r_page = await client.get(
            "/api/v1/research/company/annual-profiles",
            params={
                "exchange": "SH",
                "fiscal_year": 2025,
                "latest_only": "true",
                "limit": 1,
                "offset": 1,
            },
        )
        assert r_page.status_code == 200
        body = r_page.json()
        assert body["total"] == 2
        assert body["returned"] == 1
        assert body["limit"] == 1
        assert body["offset"] == 1

        assert (
            await client.get("/api/v1/research/company/annual-profiles", params={"limit": 0})
        ).status_code == 422
        assert (
            await client.get("/api/v1/research/company/annual-profiles", params={"offset": -1})
        ).status_code == 422

    assert released["count"] >= 3
    assert annual_profile_reader()._validated_records == {}
    _annual_profile_reader_for_root.cache_clear()


def test_writer_upsert_hook_updates_existing_index_without_creating_one_unasked(
    tmp_path, monkeypatch
):
    # 1. Without an existing index, writer.persist does NOT create one.
    output_root = tmp_path / "output"
    writer = CompanyProfileResearchWriter(output_root)
    r1 = _make_base_record(
        writer,
        work_id="w-first",
        instrument_id="600000.SH",
        review_status="completed",
    )
    db_path = output_root / READ_INDEX_FILENAME
    assert not db_path.exists()

    # 2. Once index exists, writer.persist updates it immediately via upsert_file.
    reader = CompanyProfileReadService(output_root)
    reader.ensure_index()
    assert db_path.is_file()

    r2 = r1.model_copy(
        update={
            "work_id": "w-second",
            "report": r1.report.model_copy(
                update={"instrument_id": "000001.SZ", "document_version": "ver-sz-1"}
            ),
            "workpaper": r1.workpaper.model_copy(
                update={
                    "report": r1.report.model_copy(
                        update={"instrument_id": "000001.SZ", "document_version": "ver-sz-1"}
                    )
                }
            ),
        }
    )
    writer.persist(r2)

    # Subsequent sync observes r2 with ZERO JSON file reads because writer already upserted it!
    observed: list[Path] = []
    real_read_bytes = Path.read_bytes
    monkeypatch.setattr(
        Path,
        "read_bytes",
        lambda self: (
            observed.append(self) if self.suffix == ".json" else None,
            real_read_bytes(self),
        )[1],
    )
    versions = reader.find_reviewed_document_versions()
    assert observed == []
    assert versions == {
        "600000.SH": {r1.report.document_version},
        "000001.SZ": {"ver-sz-1"},
    }

    # 3. Structural V3 guards exclude empty-elements / wrong-namespace / blank-work_id files.
    monkeypatch.setattr(Path, "read_bytes", real_read_bytes)
    bad_templates = [
        ("z-empty-elements.json", {"elements": {}}),
        ("z-wrong-ns.json", {"storage_namespace": "other_ns"}),
        ("z-blank-work-id.json", {"work_id": "   "}),
    ]
    base_json = json.loads((writer.output_root / "w-first.json").read_text(encoding="utf-8"))
    for fname, patch in bad_templates:
        mutated = copy.deepcopy(base_json)
        mutated["report"]["instrument_id"] = "600999.SH"
        mutated["report"]["document_version"] = f"ver-{fname}"
        if "elements" in patch:
            mutated["workpaper"]["elements"] = patch["elements"]
        else:
            mutated.update(patch)
        (writer.output_root / fname).write_text(
            json.dumps(mutated, ensure_ascii=False), encoding="utf-8"
        )
    assert "600999.SH" not in reader.find_reviewed_document_versions()

    # 4. Corrupt index never breaks writer.persist durability.
    db_path.write_bytes(b"corrupt")
    r3 = r2.model_copy(update={"work_id": "w-third"})
    written_path = writer.persist(r3)
    assert written_path.is_file()
    assert _CompanyProfileReadIndex(output_root).sync() is True
    assert reader.research_profile_index()["total"] == 3
