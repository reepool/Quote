"""6.HL1 offline S3 delivery consistency proof (0 network calls, 0 live LLM calls).

Proves three engineering invariants required for S3 (company_profile_acceptance_program.md §5):
  1. Real 100-company seal + inspect validation via hosted_batch_runner.py (v5 metric policy,
     all REQUIRED_POLICIES, COMPANY_BUDGET, native caches, zero secrets copied).
  2. Stop/Resume consistency on hosted_batch_runner.py:
       - Scenario A (`first-gate` -> `rest` on 4 mock companies): Stage A completes 2 companies;
         Stage B resumes the same runtime root without re-dispatching the first 2 companies
         (launches_count=2, total 4 unique admissions, group clock preserved, 4/4
         query_export_fresh_equal=True).
       - Scenario B (`STOP_DISPATCH` mid-queue halt -> remove -> `mode="all"` resume): halts
         cleanly after in-flight drain, then resumes only undispatched companies (total 4 unique
         admissions, 0 duplicate launches, 4/4 query_export_fresh_equal=True).
  3. Same-version idempotent update via authoritative CompanyProfileResearchWriter +
     commit_research_profile_write + CompanyProfileReadService: persisting the exact same
     CompanyProfileRuntimeRecordV3 twice for the same (instrument_id, document_version,
     processing_identity, work_id) produces 0 duplicate files/records/facts/metrics and
     byte-identical query(), research_profile(), export(), and fresh reader outputs.

Writes engineering/s3-consistency-proof.json and cleans up all temporary QuoteBak proof dirs.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import types
from copy import deepcopy
from pathlib import Path
from typing import Any

REPO = Path("/home/python/Quote")
HERE = Path(__file__).resolve().parent
CARD = HERE.parent
BAK = REPO / "data/QuoteBak"
RUNNER_DIR = (
    REPO
    / "openspec/changes/restore-company-profile-llm-led-generalization"
    / "workpaper-s3-preflight-optimization-20261209/engineering"
)

if str(RUNNER_DIR) not in sys.path:
    sys.path.insert(0, str(RUNNER_DIR))
import hosted_batch_runner as runner

NETWORK_ATTEMPTS: list[str] = []


def offline_audit_hook(event: str, _args: Any) -> None:
    if event in {"socket.getaddrinfo", "socket.connect", "socket.connect_ex", "socket.sendto"}:
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError(f"6.HL1 consistency proof forbids network: {event}")


def canonical_sha256(value: Any) -> str:
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def bootstrap_minimal_packages() -> None:
    repo_str = str(REPO)
    sys.path[:] = [repo_str] + [p for p in sys.path if p != repo_str]
    os.chdir(REPO)
    for mod_name in list(sys.modules):
        if mod_name in {"research", "utils"} or mod_name.startswith(("research.", "utils.")):
            del sys.modules[mod_name]
    for name in ("research", "research.company_profile", "research.providers", "utils"):
        mod = types.ModuleType(name)
        mod.__path__ = [str(REPO.joinpath(*name.split(".")))]
        sys.modules[name] = mod
    from utils import logging_manager

    logging_manager.LoggingManager().configure(
        logging_manager.LogConfig(enable_console=False, enable_file=False)
    )
    for name in dir(logging_manager):
        if name.endswith("_logger") or name in (
            "logger",
            "LogContext",
            "log_execution",
            "log_performance",
        ):
            setattr(sys.modules["utils"], name, getattr(logging_manager, name))


class MockHostedAdapter:
    """In-process deterministic mock of hosted_execution.py for stop/resume proofs."""

    def __init__(
        self,
        seal_root: Path,
        outcomes: dict[str, dict[str, Any]],
        *,
        stop_after_starts: int | None = None,
    ) -> None:
        self.seal_root = seal_root
        self.outcomes = outcomes
        self.stop_after_starts = stop_after_starts
        self._lock = threading.Lock()
        self._states: dict[str, dict[str, Any]] = {}
        self.started_order: list[str] = []
        self.in_flight_now = 0
        self.peak_in_flight = 0

    def start(self, run_directory: Path, command: list[str], **kwargs: Any) -> dict[str, Any]:
        del command, kwargs
        code = run_directory.name
        cfg = self.outcomes.get(code, {"success": True, "review_status": "completed", "delay": 0.05})
        run_directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        with self._lock:
            self.started_order.append(code)
            started_so_far = len(self.started_order)
            self.in_flight_now += 1
            self.peak_in_flight = max(self.peak_in_flight, self.in_flight_now)
            self._states[str(run_directory)] = {
                "state": "not-terminal",
                "result": "unknown",
                "submission": {"state": "submitted", "returncode": 0},
            }
        if self.stop_after_starts is not None and started_so_far == self.stop_after_starts:
            (self.seal_root / "STOP_DISPATCH").write_text("stop_for_resume_proof\n", encoding="utf-8")

        def finish() -> None:
            time.sleep(cfg.get("delay", 0.05))
            summary = {
                "instrument_id": code,
                "state": "completed" if cfg.get("success", True) else "failed",
                "review_status": cfg.get("review_status", "completed"),
                "success": bool(cfg.get("success", True)),
                "query_export_fresh_equal": bool(cfg.get("success", True)),
                "failure_detail": None if cfg.get("success", True) else "mock_error",
                "failure_key": None if cfg.get("success", True) else "mock_error",
                "physical_requests": cfg.get("physical_requests", 10),
                "conservative_tokens": cfg.get("conservative_tokens", 100000),
                "recoveries": cfg.get("recoveries", 0),
                "terminal_wall": time.time(),
            }
            runner.write_json(
                self.seal_root / "companies" / code / "business-terminal.json", summary, once=True
            )
            with self._lock:
                self.in_flight_now -= 1
                self._states[str(run_directory)] = {
                    "state": "terminal",
                    "result": cfg.get("host_result", "normal"),
                    "finished_at": time.time(),
                }

        threading.Thread(target=finish, daemon=True).start()
        return self.status(run_directory)

    def status(self, run_directory: Path) -> dict[str, Any]:
        with self._lock:
            return deepcopy(self._states[str(run_directory)])


def _authorize_temp_seal(seal_dir: Path) -> dict[str, Any]:
    frozen = runner.verify_seal(seal_dir, require_authority=False)
    runner.write_json(
        seal_dir / "approval.json",
        {
            "authorization_status": "authorized",
            "approval_reference": "OFFLINE_CONSISTENCY_PROOF_ONLY",
            "seal_sha256": runner.sha256_file(seal_dir / "seal.json"),
            "order": frozen["order"],
            "group_budget": frozen["group_budget"],
        },
        once=True,
    )
    return frozen


def _build_subset_inputs(work_dir: Path, count: int) -> tuple[Path, Path, Path]:
    cohort = runner.read_json(CARD / "source/cohort.json")
    cache = runner.read_json(CARD / "source/cache-index.json")
    plans_idx = runner.read_json(CARD / "plans/index.json")

    subset_order = cohort["order"][:count]
    subset_set = set(subset_order)

    sub_cohort = {
        **cohort,
        "order": subset_order,
        "companies": [c for c in cohort["companies"] if c["instrument_id"] in subset_set],
    }
    sub_cohort_path = work_dir / "subset-cohort.json"
    runner.write_json(sub_cohort_path, sub_cohort, once=False)
    sub_cohort_sha = runner.sha256_file(sub_cohort_path)

    sub_cache = {
        **cache,
        "input_cohort_path": str(sub_cohort_path),
        "input_cohort_sha256": sub_cohort_sha,
        "pdf_count": len(subset_order),
        "assets": {code: cache["assets"][code] for code in subset_order},
    }
    sub_cache_path = work_dir / "subset-cache-index.json"
    runner.write_json(sub_cache_path, sub_cache, once=False)

    sub_plans_dir = work_dir / "subset-plans"
    sub_plans_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    sub_plan_rows: list[dict[str, Any]] = []
    for row in plans_idx["plans"]:
        if row["instrument_id"] not in subset_set:
            continue
        src_plan = (CARD / "plans" / row["path"]).resolve()
        dst_plan = sub_plans_dir / src_plan.name
        shutil.copyfile(src_plan, dst_plan)
        sub_plan_rows.append({**row, "path": dst_plan.name, "sha256": runner.sha256_file(dst_plan)})

    sub_plans_idx = {
        **plans_idx,
        "cohort_sha256": sub_cohort_sha,
        "plans": sub_plan_rows,
    }
    sub_plans_idx_path = sub_plans_dir / "index.json"
    runner.write_json(sub_plans_idx_path, sub_plans_idx, once=False)
    return sub_cohort_path, sub_cache_path, sub_plans_idx_path


def proof_1_full_100_seal_and_inspect() -> dict[str, Any]:
    """Verify all 100 S3 plans + caches pass hosted_batch_runner.seal and inspect."""
    seal_dir = Path(tempfile.mkdtemp(prefix="company-profile-6hl-proof-seal100-", dir=BAK))
    os.chmod(seal_dir, 0o700)
    host_dir = BAK / f"company-profile-6hb-b2-{seal_dir.name}"
    try:
        seal_res = runner.seal(
            seal_dir,
            cohort_file=CARD / "source/cohort.json",
            cache_index_file=CARD / "source/cache-index.json",
            plans_index_file=CARD / "plans/index.json",
            max_in_flight=10,
            card="6.HL",
        )
        inspect_res = runner.inspect(seal_dir)
        v5_ok = all(
            item["workpaper_metric_format_policy"] == runner.V5_METRIC_FORMAT_POLICY
            for item in inspect_res["items"]
        )
        if seal_res["plans"] != 100 or seal_res["native_cached"] != 100 or seal_res["secrets_copied"]:
            raise AssertionError(f"Unexpected 100-company seal result: {seal_res}")
        if inspect_res["companies_verified"] != 100 or inspect_res["supplier_calls"] != 0 or not v5_ok:
            raise AssertionError("100-company inspect validation failed")
        return {
            "state": "passed",
            "seal_state": seal_res["state"],
            "inspect_state": inspect_res["state"],
            "plans_verified": inspect_res["companies_verified"],
            "native_cached": seal_res["native_cached"],
            "all_plans_v5_policy_verified": v5_ok,
            "workpaper_metric_format_policy": runner.V5_METRIC_FORMAT_POLICY,
            "secrets_copied": seal_res["secrets_copied"],
            "supplier_calls": inspect_res["supplier_calls"],
            "network_attempts": list(inspect_res["network_attempts"]),
        }
    finally:
        os.chdir(REPO)
        shutil.rmtree(seal_dir, ignore_errors=True)
        shutil.rmtree(host_dir, ignore_errors=True)


def proof_2_stop_resume_dispatch() -> dict[str, Any]:
    """Prove first-gate -> rest AND STOP_DISPATCH mid-queue halt -> remove -> all resume."""
    work_dir = Path(tempfile.mkdtemp(prefix="company-profile-6hl-proof-subset-", dir=BAK))
    seal_a = Path(tempfile.mkdtemp(prefix="company-profile-6hl-proof-gate-", dir=BAK))
    seal_b = Path(tempfile.mkdtemp(prefix="company-profile-6hl-proof-stop-", dir=BAK))
    for d in (work_dir, seal_a, seal_b):
        os.chmod(d, 0o700)
    host_a_dir = BAK / f"company-profile-6hb-b2-{seal_a.name}"
    host_b_dir = BAK / f"company-profile-6hb-b2-{seal_b.name}"
    try:
        sub_cohort, sub_cache, sub_plans = _build_subset_inputs(work_dir, count=4)

        # --- Scenario A: first-gate (2) -> rest (2) on the exact same runtime root ---
        runner.seal(
            seal_a,
            cohort_file=sub_cohort,
            cache_index_file=sub_cache,
            plans_index_file=sub_plans,
            max_in_flight=2,
            card="6.HL-proof",
        )
        frozen_a = _authorize_temp_seal(seal_a)
        order_a = list(frozen_a["order"])
        outcomes_a = {
            c: {
                "success": True,
                "review_status": "completed_with_open_findings" if i == 1 else "completed",
                "delay": 0.08,
                "physical_requests": 11,
                "conservative_tokens": 300000,
            }
            for i, c in enumerate(order_a)
        }
        host_a1 = MockHostedAdapter(seal_a, outcomes_a)
        st_a1 = runner.dispatch(
            seal_a,
            mode="first-gate",
            gate_size=2,
            max_in_flight=2,
            launch_stagger_seconds=0.01,
            host_adapter=host_a1,
            poll_interval=0.01,
        )
        clock_before = runner.read_json(seal_a / "group-start.json")
        if (
            st_a1["state"] != "awaiting_rest_after_gate"
            or st_a1["completed_count"] != 2
            or st_a1["launches_count"] != 2
            or host_a1.started_order != order_a[:2]
            or st_a1["undispatched_total"] != order_a[2:]
        ):
            raise AssertionError(f"Stage A first-gate unexpected state: {st_a1}")

        host_a2 = MockHostedAdapter(seal_a, outcomes_a)
        st_a2 = runner.dispatch(
            seal_a,
            mode="rest",
            gate_size=2,
            max_in_flight=2,
            launch_stagger_seconds=0.01,
            host_adapter=host_a2,
            poll_interval=0.01,
        )
        clock_after = runner.read_json(seal_a / "group-start.json")
        admissions_a = sorted(p.stem for p in (seal_a / "admissions").glob("*.json"))
        all_eq_a = all(r.get("query_export_fresh_equal") is True for r in st_a2["results"])
        if (
            st_a2["state"] != "terminal"
            or st_a2["completed_count"] != 4
            or st_a2["failed_count"] != 0
            or st_a2["launches_count"] != 2
            or host_a2.started_order != order_a[2:]
            or set(host_a1.started_order) & set(host_a2.started_order)
            or sorted(order_a) != admissions_a
            or clock_after != clock_before
            or not all_eq_a
        ):
            raise AssertionError(f"Stage B rest unexpected state: {st_a2}")

        # --- Scenario B: STOP_DISPATCH mid-queue halt -> remove -> mode="all" resume ---
        runner.seal(
            seal_b,
            cohort_file=sub_cohort,
            cache_index_file=sub_cache,
            plans_index_file=sub_plans,
            max_in_flight=2,
            card="6.HL-proof",
        )
        frozen_b = _authorize_temp_seal(seal_b)
        order_b = list(frozen_b["order"])
        outcomes_b = {
            c: {
                "success": True,
                "review_status": "completed",
                "delay": 0.12,
                "physical_requests": 10,
                "conservative_tokens": 250000,
            }
            for c in order_b
        }
        host_b1 = MockHostedAdapter(seal_b, outcomes_b, stop_after_starts=2)
        st_b1 = runner.dispatch(
            seal_b,
            mode="all",
            max_in_flight=2,
            launch_stagger_seconds=0.01,
            host_adapter=host_b1,
            poll_interval=0.01,
        )
        if (
            st_b1["stop_reason"] != "explicit_stop_dispatch"
            or st_b1["in_flight"] != []
            or st_b1["completed_count"] != 2
            or host_b1.started_order != order_b[:2]
            or st_b1["undispatched_total"] != order_b[2:]
        ):
            raise AssertionError(f"STOP_DISPATCH halt unexpected state: {st_b1}")

        (seal_b / "STOP_DISPATCH").unlink()
        host_b2 = MockHostedAdapter(seal_b, outcomes_b)
        st_b2 = runner.dispatch(
            seal_b,
            mode="all",
            max_in_flight=2,
            launch_stagger_seconds=0.01,
            host_adapter=host_b2,
            poll_interval=0.01,
        )
        admissions_b = sorted(p.stem for p in (seal_b / "admissions").glob("*.json"))
        all_eq_b = all(r.get("query_export_fresh_equal") is True for r in st_b2["results"])
        if (
            st_b2["state"] != "terminal"
            or st_b2["stop_reason"] is not None
            or st_b2["completed_count"] != 4
            or st_b2["failed_count"] != 0
            or st_b2["launches_count"] != 2
            or host_b2.started_order != order_b[2:]
            or set(host_b1.started_order) & set(host_b2.started_order)
            or sorted(order_b) != admissions_b
            or not all_eq_b
        ):
            raise AssertionError(f"STOP_DISPATCH resume unexpected state: {st_b2}")

        return {
            "state": "passed",
            "scenario_a_first_gate_then_rest": {
                "cohort_order": order_a,
                "stage_a_mode": "first-gate",
                "stage_a_state": st_a1["state"],
                "stage_a_started": host_a1.started_order,
                "stage_a_launches_count": st_a1["launches_count"],
                "stage_a_completed_count": st_a1["completed_count"],
                "stage_b_mode": "rest",
                "stage_b_state": st_a2["state"],
                "stage_b_started": host_a2.started_order,
                "stage_b_launches_count": st_a2["launches_count"],
                "first_two_not_redispatched": not bool(
                    set(host_a1.started_order) & set(host_a2.started_order)
                ),
                "total_unique_admissions": len(admissions_a),
                "final_completed_count": st_a2["completed_count"],
                "group_clock_preserved": clock_after == clock_before,
                "all_query_export_fresh_equal": all_eq_a,
            },
            "scenario_b_stop_dispatch_halt_and_resume": {
                "cohort_order": order_b,
                "halt_stop_reason": st_b1["stop_reason"],
                "halt_started": host_b1.started_order,
                "halt_completed_after_drain": st_b1["completed_count"],
                "halt_in_flight": st_b1["in_flight"],
                "halt_undispatched_total": st_b1["undispatched_total"],
                "resume_mode": "all",
                "resume_started": host_b2.started_order,
                "resume_launches_count": st_b2["launches_count"],
                "already_completed_not_redispatched": not bool(
                    set(host_b1.started_order) & set(host_b2.started_order)
                ),
                "total_unique_admissions": len(admissions_b),
                "final_completed_count": st_b2["completed_count"],
                "final_stop_reason": st_b2["stop_reason"],
                "all_query_export_fresh_equal": all_eq_b,
            },
            "llm_calls": 0,
            "network_attempts": list(NETWORK_ATTEMPTS),
        }
    finally:
        for d in (work_dir, seal_a, seal_b, host_a_dir, host_b_dir):
            shutil.rmtree(d, ignore_errors=True)


def proof_3_same_version_idempotent_update() -> dict[str, Any]:
    """Prove authoritative writer same-version double persist produces 0 duplicate writes."""
    bootstrap_minimal_packages()
    from research.company_profile.core_assessment_projection import (
        CompanyProfileCoreAssessment,
        CoreDimensionAssessment,
    )
    from research.company_profile.execution import (
        CompanyProfileTokenBudget,
        build_execution_record,
    )
    from research.company_profile.models import ReportIdentity
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import (
        CompanyProfileResearchWriter,
        CompanyProfileRuntimeRecordV3,
    )
    from research.company_profile.workpaper import (
        ELEMENT_LABELS,
        WorkpaperDraftResponse,
        bind_workpaper_draft,
    )
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    from research.company_profile.workpaper_sections import (
        SectionSelection,
        build_section_packet,
        index_sections,
    )

    cohort = runner.read_json(CARD / "source/cohort.json")
    sample = cohort["companies"][0]
    code = sample["instrument_id"]
    doc_ver = sample["document_version"]
    asset_id = sample["asset_id"]
    pub_at = sample["published_at"]

    work_dir = Path(tempfile.mkdtemp(prefix="company-profile-6hl-proof-idem-", dir=BAK))
    os.chmod(work_dir, 0o700)
    try:
        output_root = work_dir / "output"
        checkpoint_root = work_dir / "checkpoints"
        checkpoint_root.mkdir(parents=True, exist_ok=True, mode=0o700)

        report = ReportIdentity(
            instrument_id=code,
            report_id=asset_id,
            document_version=doc_ver,
            report_period="2025-12-31",
            published_at=pub_at,
            document_type="annual_report",
        )
        pages = (
            {"page": 1, "text": "目录\n第三节 经营分析........2\n第四节 其他........4\n"},
            {
                "page": 2,
                "text": (
                    "第三节 经营分析\n一、主要业务\n公司主营工程机械及核心零部件的研发、制造和销售。\n"
                    "二、收入分析\n单位：亿元\n科目    本期    上期\n"
                ),
            },
            {
                "page": 3,
                "text": "营业收入    100.00    95.00\n三、风险因素\n受宏观周期波动影响。\n",
            },
            {"page": 4, "text": "第四节 其他\n不属于本次画像范围。\n"},
        )
        idx = index_sections(pages)
        selection = SectionSelection(
            selected_section_ids=tuple(
                s.section_id for s in idx if s.level == 0 and "经营分析" in s.section_path[-1]
            ),
            rationale="Controlled offline idempotency fixture.",
            deferred=("其他章节未读",),
            stop_reason="Bounded fixture.",
        )
        packet = build_section_packet(report, pages, idx, selection)
        evidence = packet.evidence
        elements: dict[str, Any] = {
            name: {
                "status": "unclear",
                "facts": [],
                "limitations": ["选定材料未定位该项，非报告未披露。"],
            }
            for name in ELEMENT_LABELS
        }
        elements["business_structure"] = {
            "status": "observed",
            "facts": [
                {
                    "fact_id": "idem-f1",
                    "text": "公司主营工程机械及核心零部件的研发、制造和销售。",
                    "subject_scope": "consolidated_group",
                    "period": "2025",
                    "evidence_ids": [evidence[0].evidence_id],
                    "metrics": [],
                }
            ],
            "limitations": [],
        }
        elements["scale_and_mix"] = {
            "status": "observed",
            "facts": [
                {
                    "fact_id": "idem-f2",
                    "text": "报告表列本期营业收入100.00亿元。",
                    "subject_scope": "consolidated_group",
                    "period": "2025",
                    "evidence_ids": [item.evidence_id for item in evidence],
                    "metrics": [
                        {
                            "name": "营业收入",
                            "raw_value": "100.00",
                            "value": "100.00",
                            "unit": "亿元",
                            "currency": "CNY",
                            "subject_scope": "consolidated_group",
                            "period": "2025",
                            "comparison_basis": "本期列",
                        }
                    ],
                }
            ],
            "limitations": [],
        }
        draft = WorkpaperDraftResponse(elements=elements)
        paper = bind_workpaper_draft(
            draft,
            report=report,
            reading_scope=packet.reading_scope,
            evidence=evidence,
            origin="controlled_fixture",
        )
        processing_identity = workpaper_processing_identity(
            real=False,
            review=True,
            metric_format_policy=runner.V5_METRIC_FORMAT_POLICY,
        )
        work_id = f"6hl-idem-{code}-{doc_ver[:12]}"
        assessment = CompanyProfileCoreAssessment(
            report=report,
            principal_business=CoreDimensionAssessment(
                dimension_id="principal_business",
                answered=False,
                missing_reason="no_accepted_evidence",
            ),
            products_services=CoreDimensionAssessment(
                dimension_id="products_services",
                answered=False,
                missing_reason="no_accepted_evidence",
            ),
            revenue_model=CoreDimensionAssessment(
                dimension_id="revenue_model",
                answered=False,
                missing_reason="no_accepted_evidence",
            ),
            core_complete=False,
        )
        execution = build_execution_record(
            report=report,
            processing_identity=processing_identity,
            scope_digests={},
            model_attempts=(),
            token_budget=CompanyProfileTokenBudget(
                total_token_budget=15_000_000,
                extract_max_output_tokens=16384,
                verify_max_output_tokens=16384,
                tokens_used=0,
                tokens_remaining=15_000_000,
            ),
            transport_retries=0,
            semantic_disputes=(),
            predecessor_lineage=(),
            scope_token_allocations={},
        )
        record = CompanyProfileRuntimeRecordV3(
            work_id=work_id,
            report=report,
            assessment=assessment,
            activated_chapters=(),
            evidence_gap_codes=(),
            provider_calls=(),
            provider_blocked=False,
            execution=execution,
            workpaper=paper,
        )

        def snapshot(export_dir: Path) -> dict[str, Any]:
            ns_dir = output_root / CompanyProfileResearchWriter.namespace
            files = sorted(p for p in ns_dir.iterdir() if p.is_file())
            file_hashes = {p.name: runner.sha256_file(p) for p in files}
            reader = CompanyProfileReadService(output_root)
            query_out = reader.query(instrument_ids=(code,))
            prof_out = reader.research_profile(code)
            export_out = reader.export((code,), export_directory=export_dir)
            annual_path = next(
                Path(p) for p in export_out["files"] if Path(p).name == "annual_profiles.json"
            )
            annual_doc = runner.read_json(annual_path)
            fresh_prof = CompanyProfileReadService(output_root).research_profile(code)
            equality = (
                query_out["profiles"] == export_out["profiles"]
                and annual_doc["profiles"] == [prof_out]
                and fresh_prof == prof_out
            )
            visible_facts = [e["fact"] for e in prof_out["facts"] if e["fact"] is not None]
            return {
                "file_count": len(files),
                "file_hashes": file_hashes,
                "delivered_count": query_out["delivered"],
                "reading_count": len(prof_out["readings"]),
                "query_sha256": canonical_sha256(query_out),
                "research_profile_sha256": canonical_sha256(prof_out),
                "export_profiles_sha256": canonical_sha256(export_out["profiles"]),
                "annual_profiles_sha256": canonical_sha256(annual_doc),
                "fresh_profile_sha256": canonical_sha256(fresh_prof),
                "query_export_fresh_equal": equality,
                "fact_count": len(visible_facts),
                "metric_count": sum(len(f["metrics"]) for f in visible_facts),
            }

        # First write via authoritative CompanyProfileResearchWriter + publication commit
        writer_1 = CompanyProfileResearchWriter(output_root, checkpoint_root=checkpoint_root)
        path_1 = writer_1.persist(record)
        snap_1 = snapshot(work_dir / "export-1")

        # Second write (fresh writer instance, exact same record & processing_identity)
        writer_2 = CompanyProfileResearchWriter(output_root, checkpoint_root=checkpoint_root)
        path_2 = writer_2.persist(record)
        snap_2 = snapshot(work_dir / "export-2")

        if (
            path_1 != path_2
            or snap_1["file_count"] != 1
            or snap_2["file_count"] != 1
            or snap_1["file_hashes"] != snap_2["file_hashes"]
            or snap_1["delivered_count"] != 1
            or snap_2["delivered_count"] != 1
            or snap_1["query_sha256"] != snap_2["query_sha256"]
            or snap_1["research_profile_sha256"] != snap_2["research_profile_sha256"]
            or snap_1["export_profiles_sha256"] != snap_2["export_profiles_sha256"]
            or snap_1["annual_profiles_sha256"] != snap_2["annual_profiles_sha256"]
            or snap_1["fresh_profile_sha256"] != snap_2["fresh_profile_sha256"]
            or snap_1["fact_count"] != snap_2["fact_count"]
            or snap_1["metric_count"] != snap_2["metric_count"]
            or not (snap_1["query_export_fresh_equal"] and snap_2["query_export_fresh_equal"])
        ):
            raise AssertionError(f"Idempotency mismatch:\nwrite1={snap_1}\nwrite2={snap_2}")

        return {
            "state": "passed",
            "writer": CompanyProfileResearchWriter.writer_name,
            "storage_namespace": CompanyProfileResearchWriter.namespace,
            "instrument_id": code,
            "document_version": doc_ver,
            "work_id": work_id,
            "same_target_path": path_1 == path_2,
            "write_1": snap_1,
            "write_2": snap_2,
            "zero_duplicate_files": snap_1["file_count"] == snap_2["file_count"] == 1,
            "record_file_sha256_identical": snap_1["file_hashes"] == snap_2["file_hashes"],
            "query_export_fresh_identical_across_writes": (
                snap_1["query_sha256"] == snap_2["query_sha256"]
                and snap_1["research_profile_sha256"] == snap_2["research_profile_sha256"]
                and snap_1["export_profiles_sha256"] == snap_2["export_profiles_sha256"]
                and snap_1["annual_profiles_sha256"] == snap_2["annual_profiles_sha256"]
                and snap_1["fresh_profile_sha256"] == snap_2["fresh_profile_sha256"]
            ),
            "fact_and_metric_counts_identical": (
                snap_1["fact_count"] == snap_2["fact_count"]
                and snap_1["metric_count"] == snap_2["metric_count"]
            ),
            "llm_calls": 0,
            "network_attempts": list(NETWORK_ATTEMPTS),
        }
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


def main() -> int:
    runner.verify_environment()
    sys.addaudithook(offline_audit_hook)
    started = time.monotonic()

    p1 = proof_1_full_100_seal_and_inspect()
    p2 = proof_2_stop_resume_dispatch()
    p3 = proof_3_same_version_idempotent_update()

    proof = {
        "schema_version": "company_profile_6hl_s3_consistency_proof.v1",
        "card": "6.HL1",
        "state": "all_s3_offline_consistency_proofs_passed",
        "verified_at": time.time(),
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "llm_calls": 0,
        "network_attempts": list(NETWORK_ATTEMPTS),
        "proof_1_full_100_seal_and_inspect": p1,
        "proof_2_stop_resume_dispatch": p2,
        "proof_3_same_version_idempotent_update": p3,
    }
    out_path = HERE / "s3-consistency-proof.json"
    out_path.write_text(json.dumps(proof, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "state": proof["state"],
                "elapsed_seconds": proof["elapsed_seconds"],
                "proof_1": p1["state"],
                "proof_2": p2["state"],
                "proof_3": p3["state"],
                "proof_sha256": runner.sha256_file(out_path),
                "llm_calls": 0,
                "network_attempts": list(NETWORK_ATTEMPTS),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
