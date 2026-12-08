"""6.HJ2 zero-model end-to-end engineering readiness verification.

Proves three mandatory gates with zero network / zero supplier LLM calls:
  1. Real asset registration -> sealed leaf -> original TaskService -> send_guard /
     receipt / ledger -> lowest transport capture on 2 real cohort companies
     (1 BJ: 920069.BJ, 1 financial: 601128.SH), verifying report_id == asset_id,
     workpaper_semantic_boundary_policy=v2 (+ wire schema clarification), and
     review_owner_binding_policy=v2.
  2. Full non-empty controlled `run` end-to-end loop through original TaskService
     (select -> extract -> v19 shard + macro WITH deliberate macro-addition ID collision
     against an existing first-read fact -> owner-binding v2 :local- allocation ->
     repair -> own final verify -> 1 core enrich -> original ResearchWriter ->
     CompanyProfileReadService query/export/annual_profiles/fresh 4-read equality).
  3. Hosted concurrency / gate / early-stop boundary tests for hosted_s2_runner.py
     (seal, inspect, first-two gate, rest with max_in_flight=4, 2-failure early stop
     preserving in-flight completion and halting undispatched companies).

Outputs engineering/readiness-proof.json and cleans up all temporary QuoteBak test dirs.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import replace
import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import time
from typing import Any
from unittest.mock import patch

REPO = Path("/home/python/Quote")
HERE = Path(__file__).resolve().parent
CARD = HERE.parent
BAK = REPO / "data/QuoteBak"

sys.path.insert(0, str(HERE))
import hosted_s2_runner as runner  # noqa: E402

NETWORK_ATTEMPTS: list[str] = []


def offline_audit_hook(event: str, _args: Any) -> None:
    if event in {"socket.getaddrinfo", "socket.connect", "socket.connect_ex", "socket.sendto"}:
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError(f"6.HJ2 readiness verification forbids network: {event}")


def canonical_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def extract_user_json(payload: dict[str, Any]) -> dict[str, Any]:
    decoder = json.JSONDecoder()
    merged: dict[str, Any] = {}
    for msg in payload.get("messages", []):
        if msg.get("role") != "user":
            continue
        content = msg.get("content", "")
        for idx, ch in enumerate(content):
            if ch != "{":
                continue
            try:
                val, end = decoder.raw_decode(content[idx:])
            except ValueError:
                continue
            if isinstance(val, dict) and not content[idx + end :].strip():
                merged.update(val)
                break
    return merged


class CaptureOnly(BaseException):
    """Stop right before any external HTTP transport IO."""


def proof_1_real_wire_capture(work_root: Path) -> dict[str, Any]:
    """Proof 1: Real seal + inspect + 2 real stocks (1 BJ + 1 financial) wire capture."""
    seal_root = work_root / "seal-proof1"
    # seal_root must be immediate child of BAK with company-profile-6hj-b-* prefix
    seal_dir = Path(tempfile.mkdtemp(prefix="company-profile-6hj-b-seal1-", dir=BAK))
    os.chmod(seal_dir, 0o700)
    try:
        seal_res = runner.seal(seal_dir)
        assert seal_res["state"] == "sealed_planned_only"
        assert seal_res["plans"] == 20 and seal_res["native_cached"] == 20
        assert seal_res["secrets_copied"] is False

        inspect_res = runner.inspect(seal_dir)
        assert inspect_res["state"] == "inspected_ready_planned_only"
        assert inspect_res["companies_verified"] == 20
        assert inspect_res["supplier_calls"] == 0

        frozen = runner.verify_seal(seal_dir, require_authority=False)
        app = Path(frozen["app"])
        runner.bootstrap_sealed_app(app, seal_dir)

        from research.company_profile import task_entry
        from research.company_profile.workpaper import SOURCE_FOLLOW_UP_FLAG
        from research.company_profile.workpaper_review import REVIEW_OWNER_BINDING_FLAG
        from research.company_profile.workpaper_semantic_policy import (
            SEMANTIC_BOUNDARY_FLAG,
            SEMANTIC_BOUNDARY_INSTRUCTIONS,
            SEMANTIC_BOUNDARY_POLICY,
        )
        from utils.llm.client import LlmClient
        from utils.llm.models import LlmConfig
        from utils.llm.orchestration import LlmPoolCoordinatorRegistry, ProviderCoordinatorRegistry
        from utils.llm.rate_limit import ProfileLimiterRegistry
        from utils.llm.transport import TransportResponse

        llm_cfg = LlmConfig.from_mapping(runner.read_json(app / "config/13_llm.json")["llm"])
        companies_by_id = {c["instrument_id"]: c for c in frozen["companies"]}

        # Write throwaway group-start.json and approval.json inside temporary seal_dir
        now_wall = time.time()
        now_mono = time.monotonic()
        runner.write_json(
            seal_dir / "group-start.json",
            {
                "started_wall": now_wall,
                "started_monotonic": now_mono,
                "deadline_monotonic": now_mono + 108000,
                "deadline_wall": now_wall + 108000,
                "business_seconds": 108000,
            },
            once=True,
        )
        runner.write_json(
            seal_dir / "approval.json",
            {
                "authorization_status": "authorized",
                "approval_reference": "CONTROLLED_OFFLINE_VERIFY_ONLY",
                "seal_sha256": runner.sha256_file(seal_dir / "seal.json"),
                "order": frozen["order"],
                "group_budget": runner.GROUP_BUDGET,
            },
            once=True,
        )

        # Select 1 BJ + 1 financial from the actual 20-company cohort
        target_codes = ["920069.BJ", "601128.SH"]
        assert companies_by_id["920069.BJ"]["exchange"] == "BJ"
        assert companies_by_id["601128.SH"]["group"] == "financial"

        stock_proofs: dict[str, Any] = {}
        for code in target_codes:
            company = companies_by_id[code]
            planned_path = Path(frozen["plans"][code]["path"])

            # 1a. Verify planned plan is rejected BEFORE gateway/marker creation
            with patch.object(task_entry, "LlmClient", side_effect=AssertionError("planned must not build client")):
                try:
                    asyncio.run(
                        task_entry.execute_configured_task(
                            action="run",
                            storage=None,
                            execution_plan_file=planned_path,
                            llm_config=llm_cfg,
                        )
                    )
                except ValueError as exc:
                    assert "explicitly authorized" in str(exc)
                else:
                    raise AssertionError(f"Planned file was not rejected: {code}")

            # 1b. Materialize throwaway authorized test plan inside temp seal_dir
            plan = runner.read_json(planned_path)
            plan["authorization_status"] = "authorized"
            plan["approval_reference"] = "CONTROLLED_OFFLINE_VERIFY_ONLY"
            test_plan_path = seal_dir / "companies" / code / "test-capture-plan.json"
            runner.write_json(test_plan_path, plan, once=True)

            exp_report = runner.expected_wire_report(company)
            assert exp_report["report_id"] == company["asset_id"]

            captured_wires: list[dict[str, Any]] = []
            captured_identities: list[dict[str, Any]] = []

            class CaptureTransport:
                async def send(self, url: str, headers: Any, payload: dict[str, Any], timeout_seconds: float) -> Any:
                    body = extract_user_json(payload)
                    all_text = "\n".join(m.get("content", "") for m in payload.get("messages", []))
                    assert body.get("report") == exp_report, f"wire report mismatch for {code}"
                    assert body.get(SEMANTIC_BOUNDARY_FLAG) == SEMANTIC_BOUNDARY_POLICY
                    assert SEMANTIC_BOUNDARY_INSTRUCTIONS in all_text

                    if "sections" in body:
                        # Stage 1: select_profile_sections -> return smallest section id to advance to extract
                        smallest = min(body["sections"], key=lambda row: row[3])
                        captured_wires.append(
                            {
                                "stage": "select_profile_sections",
                                "model": payload["model"],
                                "report_id": body["report"]["report_id"],
                                "asset_id_matches": body["report"]["report_id"] == company["asset_id"],
                                "section_guide_version": body.get("section_guide_version"),
                                "semantic_boundary_policy": body.get(SEMANTIC_BOUNDARY_FLAG),
                                "semantic_boundary_instructions_present": True,
                                "heading_count": len(body["sections"]),
                                "payload_sha256": hashlib.sha256(canonical_bytes(payload)).hexdigest(),
                            }
                        )
                        reply = {
                            "selected_section_ids": [smallest[0]],
                            "rationale": "Controlled offline capture step only.",
                            "deferred": [],
                            "stop_reason": "Capture only.",
                        }
                        return TransportResponse(
                            status_code=200,
                            data={
                                "model": payload["model"],
                                "choices": [
                                    {
                                        "message": {"content": json.dumps(reply, ensure_ascii=False)},
                                        "finish_reason": "stop",
                                    }
                                ],
                                "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                            },
                        )

                    # Stage 2: extract_profile_workpaper -> verify schema boundary adjustment & abort!
                    schema_clarified = (
                        "never external industry-wide totals" in all_text
                        and "THIS company's own specified business, product or industry-classified operating row" in all_text
                    )
                    assert schema_clarified, f"semantic_boundary_wire_schema missing on extract for {code}"
                    captured_wires.append(
                        {
                            "stage": "extract_profile_workpaper",
                            "model": payload["model"],
                            "report_id": body["report"]["report_id"],
                            "asset_id_matches": body["report"]["report_id"] == company["asset_id"],
                            "semantic_boundary_policy": body.get(SEMANTIC_BOUNDARY_FLAG),
                            "semantic_boundary_instructions_present": True,
                            "semantic_boundary_wire_schema_present": schema_clarified,
                            "payload_sha256": hashlib.sha256(canonical_bytes(payload)).hexdigest(),
                        }
                    )
                    raise CaptureOnly

                async def close(self) -> None:
                    pass

            wire = CaptureTransport()

            def client_factory(configuration: Any, *, physical_budget: Any) -> LlmClient:
                return LlmClient(
                    configuration,
                    transport=wire,
                    owns_transport=True,
                    physical_budget=physical_budget,
                    environment={p.api_key_env: "CONTROLLED_OFFLINE_KEY" for p in configuration.profiles.values()},
                    limiter_registry=ProfileLimiterRegistry(),
                    provider_coordinator_registry=ProviderCoordinatorRegistry(),
                    pool_coordinator_registry=LlmPoolCoordinatorRegistry(),
                    random_source=lambda: 0.0,
                )

            orig_exec_pub = task_entry.execute_published_task

            async def spy_exec_pub(*args: Any, **kwargs: Any) -> Any:
                ident = kwargs.get("processing_identity") or {}
                captured_identities.append(
                    {
                        "section_guide_version": ident.get("section_guide_version"),
                        "workpaper_review_policy": ident.get("workpaper_review_policy"),
                        "workpaper_semantic_boundary_policy": ident.get(SEMANTIC_BOUNDARY_FLAG),
                        "workpaper_review_owner_binding_policy": ident.get(REVIEW_OWNER_BINDING_FLAG),
                        "focused_review_shard_size": ident.get("focused_review_shard_size"),
                        SOURCE_FOLLOW_UP_FLAG: ident.get(SOURCE_FOLLOW_UP_FLAG),
                        "workpaper_subject_scope_limit_policy": ident.get("workpaper_subject_scope_limit_policy"),
                    }
                )
                return await orig_exec_pub(*args, **kwargs)

            orig_transport_send = task_entry._TaskReceiptTransport.send
            guarded_send = runner._make_send_guard(
                seal_dir, exp_report, set(runner.ALLOWED_HOSTS), orig_transport_send
            )
            deps = runner.build_company_dependencies(frozen, company, initialize=True)

            with (
                patch.object(task_entry, "LlmClient", client_factory),
                patch.object(task_entry, "load_project_environment", lambda: None),
                patch.object(task_entry, "execute_published_task", spy_exec_pub),
                patch.object(task_entry._TaskReceiptTransport, "send", guarded_send),
                patch.dict(os.environ, {p.api_key_env: "CONTROLLED_OFFLINE_KEY" for p in llm_cfg.profiles.values()}),
            ):
                try:
                    asyncio.run(
                        task_entry.execute_configured_task(
                            action="run",
                            execution_plan_file=test_plan_path,
                            llm_config=llm_cfg,
                            **deps,
                        )
                    )
                except CaptureOnly:
                    pass
                else:
                    raise AssertionError(f"Did not reach CaptureOnly on extract for {code}")

            assert len(captured_wires) == 2
            assert len(captured_identities) == 1
            ident_seen = captured_identities[0]
            assert ident_seen["workpaper_semantic_boundary_policy"] == "company_profile_semantic_boundary.v2"
            assert (
                ident_seen["workpaper_review_owner_binding_policy"]
                == "unique_existing_fact_id_and_review_local_additions.v2"
            )
            assert ident_seen["workpaper_review_policy"] == "company_profile_workpaper_review.v19.focused-source-review"
            assert ident_seen["section_guide_version"] == "company_profile_section_guide.2026-12-06.focused-review.v11"
            assert ident_seen["focused_review_shard_size"] == 10
            assert ident_seen[SOURCE_FOLLOW_UP_FLAG] is True

            run_root = Path(plan["checkpoint_root"]) / "executions" / plan["run_id"]
            receipts = sorted(p.name for p in (run_root / "receipts").glob("*.json"))
            ledger = runner.read_json(run_root / "budget.json")
            assert receipts == ["001.json", "002.json"]
            assert ledger["physical_requests"] == 2
            assert not (seal_dir / "BLOCK_SENDS").exists()

            stock_proofs[code] = {
                "instrument_id": code,
                "name": company["name"],
                "exchange": company["exchange"],
                "group": company["group"],
                "asset_id": company["asset_id"],
                "report_id_equals_asset_id": True,
                "planned_rejected_before_client": True,
                "send_guard_passed": True,
                "receipts_written": receipts,
                "ledger_physical_requests": ledger["physical_requests"],
                "bound_processing_identity": ident_seen,
                "captured_wires": captured_wires,
            }

        return {
            "state": "passed",
            "seal_state": seal_res["state"],
            "inspect_companies_verified": inspect_res["companies_verified"],
            "stocks": stock_proofs,
            "real_supplier_requests": 0,
            "network_attempts": list(NETWORK_ATTEMPTS),
        }
    finally:
        logging.shutdown()
        shutil.rmtree(seal_dir, ignore_errors=True)
        if seal_root.exists():
            shutil.rmtree(seal_root, ignore_errors=True)


def proof_2_full_controlled_run_with_id_collision(work_root: Path) -> dict[str, Any]:
    """Proof 2: Full non-empty controlled `run` with macro addition ID collision + core enrich + 4-read equality."""
    run_dir = Path(tempfile.mkdtemp(prefix="company-profile-6hj-b-ctrl-", dir=BAK))
    os.chmod(run_dir, 0o700)
    try:
        runner.bootstrap_sealed_app(REPO, run_dir)
        from research.business_profile_production_operations import (
            register_business_profile_shared_annual_report_asset,
        )
        from research.company_profile import task_entry
        from research.company_profile.reads import CompanyProfileReadService
        from research.company_profile.workpaper import (
            ELEMENT_LABELS,
            SOURCE_FOLLOW_UP_FLAG,
            WORKPAPER_FOCUSED_REVIEW_POLICY,
        )
        from research.company_profile.workpaper_llm import FOCUSED_REVIEW_SECTION_GUIDE_VERSION
        from research.company_profile.workpaper_review import (
            REVIEW_LOCAL_ADDITIONS_POLICY,
            REVIEW_OWNER_BINDING_FLAG,
        )
        from research.company_profile.workpaper_semantic_policy import (
            COMPLEMENTARY_READING_INSTRUCTIONS,
            SEMANTIC_BOUNDARY_FLAG,
            SEMANTIC_BOUNDARY_INSTRUCTIONS,
            SEMANTIC_BOUNDARY_POLICY,
        )
        from research.storage import ResearchStorageManager
        from tests.unit.test_research.test_business_profile_pdf_artifacts import _pdf_bytes
        from utils.config_manager import ResearchConfig, ResearchStorageConfig
        from utils.llm.models import LlmConfig
        from utils.llm.transport import TransportResponse

        # Build a synthetic fixture PDF completely unrelated to the 20 unseen S2 companies
        code = "600000.SH"
        page_1 = "1. Business Overview and Discussion"
        text_main = "The company manufactures industrial automation control equipment and companion software."
        text_collision_existing = "The company serves manufacturing customers through direct and distributor sales."
        text_macro_omission = "Smart sensor modules are supplied to new energy equipment and rail transit buyers."
        text_revenue_model = "Revenue is recognized upon equipment acceptance and annual maintenance service contracts."
        page_2 = " ".join([text_main, text_collision_existing, text_macro_omission, text_revenue_model])

        pdf_path = run_dir / "synthetic-fixture.pdf"
        raw_pdf = _pdf_bytes([page_1, page_2])
        pdf_path.write_bytes(raw_pdf)
        pdf_sha = hashlib.sha256(raw_pdf).hexdigest()
        asset_id = f"synthetic-asset-{pdf_sha[:12]}"

        class SyntheticAssetAccess:
            def get_effective_asset(self, instrument_id: str, **kwargs: Any) -> dict[str, Any] | None:
                if instrument_id != code:
                    return None
                return {
                    "asset_id": asset_id,
                    "instrument_id": code,
                    "fiscal_year": 2025,
                    "report_period": "2025-12-31",
                    "announcement_id": "synthetic-ann-001",
                    "attachment_id": "synthetic-att-001",
                    "version_id": "synthetic-ver-001",
                    "content_hash": pdf_sha,
                    "source": "cninfo",
                    "source_announcement_id": "synthetic-src-001",
                    "published_at": "2026-04-20T00:00:00+08:00",
                    "first_available_at": "2026-04-20T00:00:00+08:00",
                    "version_available_at": "2026-04-20T00:00:00+08:00",
                    "variant": "original",
                    "is_correction": False,
                    "is_full_report": 1,
                    "decision_state": "effective",
                    "availability": "local_valid",
                    "visibility_state": "production",
                    "canonical_path": str(pdf_path),
                    "path": str(pdf_path),
                    "archive_path": str(pdf_path),
                    "source_file_id": asset_id,
                    "observation_version": "synthetic-ver-001",
                }

            def exact_observation_handle(self, request: Any, *, authorized: bool = False, **kwargs: Any) -> dict[str, Any]:
                assert authorized and not request.allow_network and request.instrument_id == code
                return {
                    "path": pdf_path,
                    "content_length": pdf_path.stat().st_size,
                    "content_hash": pdf_sha,
                    "file_handle": pdf_path.open("rb"),
                }

        assets = SyntheticAssetAccess()
        db_path = str(run_dir / "research.db")
        storage = ResearchStorageManager(
            ResearchConfig(
                storage=ResearchStorageConfig(
                    db_path=db_path,
                    financials_db_path=db_path,
                    valuation_db_path=db_path,
                    interests_db_path=db_path,
                    quotes_db_path=str(run_dir / "quotes.db"),
                    attach_quotes_db=False,
                )
            )
        )
        storage.initialize()
        register_business_profile_shared_annual_report_asset(
            storage=storage, asset=assets.get_effective_asset(code)
        )

        raw_llm = runner.read_json(REPO / "config/13_llm.json")["llm"]
        base_cfg = LlmConfig.from_mapping(raw_llm)
        llm_cfg = replace(
            base_cfg,
            profiles={n: replace(p, api_key_env="TEST_LLM_KEY") for n, p in base_cfg.profiles.items()},
        )
        out_root = run_dir / "output"
        reader = CompanyProfileReadService(out_root)

        wire_rows: list[dict[str, Any]] = []
        allocated_local_ids: list[str] = []
        budgets_seen: list[int] = []

        def mk_fact(fid: str, text: str) -> dict[str, Any]:
            return {
                "fact_id": fid,
                "text": text,
                "subject_scope": "consolidated_group",
                "period": "2025",
                "evidence_ids": ["source-0002"],
                "metrics": [],
            }

        class ControlledWire:
            def __init__(self, budget: Any) -> None:
                self.budget = budget
                self.reading = 0

            async def close(self) -> None:
                pass

            async def send(self, url: str, headers: Any, payload: dict[str, Any], timeout_seconds: float) -> Any:
                body = extract_user_json(payload)
                all_text = "\n".join(m.get("content", "") for m in payload.get("messages", []))
                assert body.get(SEMANTIC_BOUNDARY_FLAG) == SEMANTIC_BOUNDARY_POLICY
                assert SEMANTIC_BOUNDARY_INSTRUCTIONS in all_text

                if "sections" in body:
                    self.reading += 1
                    assert self.reading <= 2
                    assert body["section_guide_version"] == FOCUSED_REVIEW_SECTION_GUIDE_VERSION
                    if self.reading == 2:
                        assert COMPLEMENTARY_READING_INSTRUCTIONS in all_text
                        assert body.get("targeted_reading", {}).get("prior_reading_scopes")
                    stage = "select"
                    reply = {
                        "selected_section_ids": [max(body["sections"], key=lambda r: r[3])[0]],
                        "rationale": "Controlled synthetic fixture section.",
                        "deferred": [],
                        "stop_reason": "Bounded.",
                    }
                elif "repair_targets" in body:
                    stage = "repair"
                    assert "never external industry-wide totals" in all_text
                    repaired = []
                    for target in body["repair_targets"]:
                        orig = target.get("original_fact")
                        if orig is not None:
                            repaired.append(orig)
                        else:
                            # Macro omission addition that collided with existing "review-add:M:macro-01"!
                            tid = target["target_fact_id"]
                            assert tid.startswith("review-add:M:macro-01:local-")
                            allocated_local_ids.append(tid)
                            repaired.append(mk_fact(tid, text_macro_omission))
                    reply = {"repaired_facts": repaired}
                elif "candidates" in body:
                    stage = "final"
                    reply = {
                        "checked_fact_ids": [f["fact_id"] for f in body["candidates"]],
                        "checks": [
                            {
                                "fact_id": f["fact_id"],
                                "accepted": True,
                                "evidence_ids": f["evidence_ids"],
                                "explanation": "Controlled own-final acceptance.",
                            }
                            for f in body["candidates"]
                        ],
                    }
                    if "source_request_context" in body:
                        reply["source_request_outcomes"] = [
                            {
                                "request_id": q["request_id"],
                                "status": "resolved",
                                "supporting_fact_ids": ["rev-answer"],
                                "reason": "Resolved by targeted enrichment reading.",
                            }
                            for q in body["source_request_context"]["requests"]
                        ]
                elif "draft" in body:
                    is_macro = len(payload["messages"]) == 3 and payload["messages"][1]["role"] == "user"
                    stage = "macro" if is_macro else "shard"
                    if is_macro:
                        findings = []
                        if self.reading == 1:
                            # Deliberate ID collision: macro finding_id='macro-01' gets prefixed to
                            # 'M:macro-01' by workpaper_review.py, producing default target_id
                            # 'review-add:M:macro-01', which ALREADY EXISTS in our first-read draft!
                            findings.append(
                                {
                                    "finding_id": "macro-01",
                                    "element": "products_services",
                                    "severity": "material",
                                    "issue_type": "material_omission",
                                    "action": "possible_omission",
                                    "affected_fact_id": None,
                                    "evidence_ids": ["source-0002"],
                                    "explanation": "遗漏智能传感器面向新能源装备与轨道交通供货的事实。",
                                }
                            )
                        source_reqs = [
                            {
                                "element": "revenue_model",
                                "question": "公司设备销售与维保服务的具体变现和收入确认方式是什么？",
                                "reason": "首读未覆盖核心变现机制。",
                                "priority": "core",
                            },
                            {
                                "element": "position",
                                "question": "是否有更多供应链上下游议价细节？",
                                "reason": "可选补充。",
                                "priority": "supplementary",
                            },
                        ]
                        reply = {
                            "reviewed_fact_ids": [],
                            "findings": findings,
                            "source_requests": source_reqs if self.reading == 1 else source_reqs[:1],
                        }
                        if "source_request_context" in body:
                            reply["source_request_outcomes"] = [
                                {
                                    "request_id": q["request_id"],
                                    "status": "unresolved",
                                    "supporting_fact_ids": [],
                                    "reason": "Deferred to candidate own-final verification.",
                                }
                                for q in body["source_request_context"]["requests"]
                            ]
                    else:
                        ids = list(body["fact_hashes"])
                        target_fid = "main" if self.reading == 1 else "rev-answer"
                        target_el = "business_structure" if self.reading == 1 else "revenue_model"
                        reply = {
                            "reviewed_fact_ids": ids,
                            "findings": [
                                {
                                    "finding_id": f"shard-{target_fid}",
                                    "element": target_el,
                                    "severity": "material",
                                    "issue_type": "other",
                                    "action": "correct",
                                    "affected_fact_id": target_fid,
                                    "evidence_ids": ["source-0002"],
                                    "explanation": "Controlled shard repair check.",
                                }
                            ],
                        }
                else:
                    stage = "extract"
                    assert "never external industry-wide totals" in all_text
                    elements = {
                        n: {
                            "status": "unclear",
                            "facts": [],
                            "narrative_facts": [],
                            "limitations": ["Not acquired in this bounded reading."],
                        }
                        for n in ELEMENT_LABELS
                    }
                    if self.reading == 1:
                        elements["business_structure"] = {
                            "status": "observed",
                            "facts": [],
                            "narrative_facts": [mk_fact("main", text_main)],
                            "limitations": [],
                        }
                        # Deliberately include an existing fact whose ID will collide with macro finding M:macro-01!
                        elements["products_services"] = {
                            "status": "observed",
                            "facts": [],
                            "narrative_facts": [mk_fact("review-add:M:macro-01", text_collision_existing)],
                            "limitations": [],
                        }
                    else:
                        elements["revenue_model"] = {
                            "status": "observed",
                            "facts": [],
                            "narrative_facts": [mk_fact("rev-answer", text_revenue_model)],
                            "limitations": [],
                        }
                    reply = {"schema_version": "company_profile_workpaper_draft.v1", "elements": elements}
                    if self.reading == 1:
                        reply["supply_chain"] = {
                            "position": {
                                "status": "observed",
                                "facts": [mk_fact("pos-1", text_main)],
                                "limitations": [],
                            }
                        }

                wire_rows.append(
                    {
                        "stage": stage,
                        "reading": self.reading,
                        "model": payload["model"],
                        "semantic_boundary_policy": body.get(SEMANTIC_BOUNDARY_FLAG),
                        "schema_clarified": "never external industry-wide totals" in all_text,
                    }
                )
                budgets_seen.append(id(self.budget))
                return TransportResponse(
                    status_code=200,
                    data={
                        "model": payload["model"],
                        "choices": [
                            {
                                "message": {"content": json.dumps(reply, ensure_ascii=False)},
                                "finish_reason": "stop",
                            }
                        ],
                        "usage": {"prompt_tokens": 120, "completion_tokens": 80, "total_tokens": 200},
                    },
                )

        clients: list[Any] = []
        orig_client = task_entry.LlmClient

        def client_factory(cfg: Any, *, physical_budget: Any) -> Any:
            wire = ControlledWire(physical_budget)
            client = orig_client(cfg, physical_budget=physical_budget, transport=wire)
            clients.append(client)
            return client

        plan = {
            "schema_version": "company_profile_task_plan.v2",
            "run_id": "6hj-controlled-collision-e2e",
            "authorization_status": "authorized",
            "approval_reference": "CONTROLLED_OFFLINE_E2E_ONLY",
            "action": "run",
            "instrument_ids": [code],
            "document_versions": {code: pdf_sha},
            "knowledge_cutoff": "2026-12-09",
            "output_root": str(out_root),
            "checkpoint_root": str(run_dir / "checkpoints"),
            "extract": task_entry.logical_route_snapshot(llm_cfg, "semantic_extraction", member_timeout_envelope=True),
            "review": task_entry.logical_route_snapshot(llm_cfg, "workpaper_review", member_timeout_envelope=True),
            "budget": dict(runner.COMPANY_BUDGET),
            "subject_scope_limits": True,
            "section_guide_version": FOCUSED_REVIEW_SECTION_GUIDE_VERSION,
            "source_gap_follow_up": True,
            "high_output_compact_mode": True,
            "review_owner_binding_policy": REVIEW_LOCAL_ADDITIONS_POLICY,
            "workpaper_review_policy": WORKPAPER_FOCUSED_REVIEW_POLICY,
            "workpaper_semantic_boundary_policy": SEMANTIC_BOUNDARY_POLICY,
            "focused_review_shard_size": 10,
        }
        plan_path = run_dir / "controlled-e2e-plan.json"
        plan_path.write_text(json.dumps(plan), encoding="utf-8")

        with (
            patch.dict(os.environ, {"TEST_LLM_KEY": "offline-only"}),
            patch.object(task_entry, "load_project_environment", lambda: None),
            patch.object(task_entry, "LlmClient", client_factory),
        ):
            result = asyncio.run(
                task_entry.execute_configured_task(
                    action="run",
                    storage=storage,
                    execution_plan_file=plan_path,
                    shared_asset_access=assets,
                    llm_config=llm_cfg,
                )
            )

        assert result["state"] == "completed", f"Controlled run failed: {result}"
        assert len(clients) == 1 and len(set(budgets_seen)) == 1
        stages = [r["stage"] for r in wire_rows]
        assert stages == ["select", "extract", "shard", "macro", "repair", "final"] * 2, f"Unexpected stages: {stages}"
        assert len(allocated_local_ids) == 1
        local_id = allocated_local_ids[0]
        assert local_id.startswith("review-add:M:macro-01:local-")

        # Verify processing_policy recorded both v2 policies
        proc_pol = result["execution_plan"]["processing_policy"]
        assert proc_pol[SEMANTIC_BOUNDARY_FLAG] == SEMANTIC_BOUNDARY_POLICY
        assert proc_pol[REVIEW_OWNER_BINDING_FLAG] == REVIEW_LOCAL_ADDITIONS_POLICY

        # Verify follow-up child did NOT recurse and persisted properly
        review_item = result["review_batch"]["items"][0]
        assert review_item["review_status"] == "completed"
        follow_res = review_item["source_gap_follow_up"]
        assert follow_res["state"] == "completed"
        child_rec = reader._latest_by_instrument(work_id=follow_res["work_id"], include_enrichments=True)[code]
        assert child_rec.execution.input_identity.processing_identity[SOURCE_FOLLOW_UP_FLAG] is False

        # Verify 4-read consistency: query == export, annual_profiles == research_profile == fresh reader
        profile = reader.research_profile(code)
        query = reader.query(instrument_ids=(code,))["profiles"]
        export = reader.export((code,), export_directory=run_dir / "export")
        annual_path = next(Path(p) for p in export["files"] if Path(p).name == "annual_profiles.json")
        fresh_profile = CompanyProfileReadService(out_root).research_profile(code)

        assert query == export["profiles"]
        assert json.loads(annual_path.read_text(encoding="utf-8"))["profiles"] == [profile]
        assert fresh_profile == profile

        # Verify BOTH original colliding fact AND new review-local addition AND enriched revenue fact survive!
        fact_map = {
            f["fact_id"]: f["fact"]["text"]
            for f in profile["facts"]
            if isinstance(f.get("fact"), dict) and f.get("state") != "superseded"
        }
        assert fact_map.get("main") == text_main, f"Unexpected main fact: {fact_map}"
        assert fact_map.get("review-add:M:macro-01") == text_collision_existing, f"Original colliding fact lost: {fact_map}"
        assert fact_map.get(local_id) == text_macro_omission, f"New review-local addition missing: {fact_map}"
        assert fact_map.get("rev-answer") == text_revenue_model, f"Enriched revenue fact missing: {fact_map}"
        assert len(profile["readings"]) >= 2

        # Verify optional supplementary gap preserved
        assert any(g.get("active") for g in profile["information_gaps"])

        ledger = runner.read_json(run_dir / "checkpoints/executions" / plan["run_id"] / "budget.json")
        assert ledger["physical_requests"] == 12

        return {
            "state": "passed",
            "stages": stages,
            "mock_physical_requests": len(wire_rows),
            "one_client_one_budget": True,
            "collision_original_fact_id": "review-add:M:macro-01",
            "collision_original_preserved": True,
            "allocated_review_local_id": local_id,
            "own_final_accepted": True,
            "core_enrich_completed": True,
            "enrich_work_id": follow_res["work_id"],
            "query_export_annual_fresh_equal": True,
            "processing_policy": proc_pol,
            "fact_ids_visible": sorted(fact_map.keys()),
            "real_supplier_requests": 0,
            "network_attempts": list(NETWORK_ATTEMPTS),
        }
    finally:
        logging.shutdown()
        shutil.rmtree(run_dir, ignore_errors=True)


class MockHostedAdapter:
    """In-process deterministic mock of hosted_execution.py for concurrency & early-stop unit tests."""

    def __init__(self, seal_root: Path, outcomes: dict[str, dict[str, Any]]) -> None:
        self.seal_root = seal_root
        self.outcomes = outcomes
        self._lock = threading.Lock()
        self._states: dict[str, dict[str, Any]] = {}
        self.started_order: list[str] = []
        self.in_flight_now = 0
        self.peak_in_flight = 0

    def start(self, run_directory: Path, command: list[str], **kwargs: Any) -> dict[str, Any]:
        code = run_directory.name
        cfg = self.outcomes.get(code, {"success": True, "review_status": "completed", "delay": 0.05})
        run_directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        with self._lock:
            self.started_order.append(code)
            self.in_flight_now += 1
            self.peak_in_flight = max(self.peak_in_flight, self.in_flight_now)
            self._states[str(run_directory)] = {
                "state": "not-terminal",
                "result": "unknown",
                "submission": {"state": "submitted", "returncode": 0},
            }

        def finish() -> None:
            time.sleep(cfg.get("delay", 0.05))
            summary = {
                "instrument_id": code,
                "state": "completed" if cfg.get("success", True) else "failed",
                "review_status": cfg.get("review_status", "completed"),
                "success": bool(cfg.get("success", True)),
                "query_export_fresh_equal": bool(cfg.get("success", True)),
                "failure_detail": None if cfg.get("success", True) else cfg.get("failure_detail", "mock_incomplete"),
                "failure_key": None if cfg.get("success", True) else cfg.get("failure_key", "mock_incomplete"),
                "physical_requests": cfg.get("physical_requests", 10),
                "conservative_tokens": cfg.get("conservative_tokens", 100000),
                "recoveries": cfg.get("recoveries", 0),
                "terminal_wall": time.time(),
            }
            runner.write_json(self.seal_root / "companies" / code / "business-terminal.json", summary, once=True)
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
            "approval_reference": "MOCK_HOST_TEST_ONLY",
            "seal_sha256": runner.sha256_file(seal_dir / "seal.json"),
            "order": frozen["order"],
            "group_budget": runner.GROUP_BUDGET,
        },
        once=True,
    )
    return frozen


def proof_3_hosted_runner_concurrency_and_early_stop() -> dict[str, Any]:
    """Proof 3: Test seal, inspect, first-two gate, rest with max_in_flight=4, and 2-failure early stop."""
    # Scenario A: first-two -> rest (max_in_flight=4, includes completed_with_open_findings)
    seal_a = Path(tempfile.mkdtemp(prefix="company-profile-6hj-b-hostA-", dir=BAK))
    seal_b = Path(tempfile.mkdtemp(prefix="company-profile-6hj-b-hostB-", dir=BAK))
    seal_c = Path(tempfile.mkdtemp(prefix="company-profile-6hj-b-hostC-", dir=BAK))
    for d in (seal_a, seal_b, seal_c):
        os.chmod(d, 0o700)
    try:
        # --- Scenario A: first-two -> rest (20/20 complete, peak concurrency = 4) ---
        runner.seal(seal_a)
        runner.inspect(seal_a)
        frozen_a = _authorize_temp_seal(seal_a)
        order = frozen_a["order"]
        outcomes_a = {
            c: {
                "success": True,
                "review_status": "completed_with_open_findings" if i % 5 == 0 else "completed",
                "delay": 0.45,
                "physical_requests": 12,
                "conservative_tokens": 500000,
            }
            for i, c in enumerate(order)
        }
        host_a1 = MockHostedAdapter(seal_a, outcomes_a)
        st_first = runner.dispatch(
            seal_a, mode="first-two", max_in_flight=4, host_adapter=host_a1, poll_interval=0.01
        )
        assert st_first["state"] == "awaiting_rest_after_first_two"
        assert st_first["completed_count"] == 2 and st_first["failed_count"] == 0
        assert len(st_first["undispatched_total"]) == 18
        assert host_a1.started_order == order[:2]
        group_clock_before = runner.read_json(seal_a / "group-start.json")

        host_a2 = MockHostedAdapter(seal_a, outcomes_a)
        st_rest = runner.dispatch(
            seal_a, mode="rest", max_in_flight=4, host_adapter=host_a2, poll_interval=0.01
        )
        group_clock_after = runner.read_json(seal_a / "group-start.json")
        assert group_clock_after == group_clock_before, "Group clock must not reset on --mode rest"
        assert st_rest["state"] == "terminal"
        assert st_rest["completed_count"] == 20 and st_rest["failed_count"] == 0
        assert st_rest["stop_reason"] is None
        assert st_rest["undispatched_total"] == []
        assert host_a2.peak_in_flight == 4, f"Expected peak_in_flight=4, got {host_a2.peak_in_flight}"
        assert (seal_a / "group-terminal.json").exists()

        # --- Scenario B: 2 failures trigger immediate early-stop while letting in-flight finish ---
        runner.seal(seal_b)
        frozen_b = _authorize_temp_seal(seal_b)
        order_b = frozen_b["order"]
        # First 4 start concurrently (max_in_flight=4):
        #   order_b[0] fails fast (0.04s)
        #   order_b[1] fails fast (0.06s) -> 2 failures!
        #   order_b[2] & order_b[3] are slower (0.20s) and succeed in flight!
        # When order_b[0] finishes at 0.04s, only 1 failure so order_b[4] may start (0.20s).
        # When order_b[1] finishes at 0.06s, failures == 2 -> stop_reason triggers!
        # Remaining order_b[5..19] MUST NOT be dispatched; in-flight order_b[2,3,4] MUST finish!
        outcomes_b = {
            order_b[0]: {"success": False, "review_status": "incomplete", "delay": 0.15, "failure_key": "err_a"},
            order_b[1]: {"success": False, "review_status": "failed", "delay": 0.30, "failure_key": "err_b"},
            order_b[2]: {"success": True, "review_status": "completed", "delay": 0.80},
            order_b[3]: {"success": True, "review_status": "completed_with_open_findings", "delay": 0.80},
            order_b[4]: {"success": True, "review_status": "completed", "delay": 0.80},
        }
        host_b = MockHostedAdapter(seal_b, outcomes_b)
        st_stop = runner.dispatch(
            seal_b, mode="all", max_in_flight=4, host_adapter=host_b, poll_interval=0.01
        )
        assert st_stop["state"] == "terminal"
        assert st_stop["stop_reason"] == "two_incomplete_chains_core_upper_bound_below_95"
        assert st_stop["failed_count"] == 2
        assert st_stop["in_flight"] == []
        assert len(host_b.started_order) <= 5
        assert len(st_stop["results"]) == len(host_b.started_order), "All in-flight workers must finish cleanly"
        assert len(st_stop["undispatched_total"]) == 20 - len(host_b.started_order)
        assert len(st_stop["undispatched_total"]) >= 15

        # --- Scenario C: --mode rest rejected if first-two gate failed ---
        runner.seal(seal_c)
        frozen_c = _authorize_temp_seal(seal_c)
        order_c = frozen_c["order"]
        outcomes_c = {
            order_c[0]: {"success": True, "delay": 0.03},
            order_c[1]: {"success": False, "review_status": "incomplete", "delay": 0.03},
        }
        host_c = MockHostedAdapter(seal_c, outcomes_c)
        st_c = runner.dispatch(
            seal_c, mode="first-two", max_in_flight=4, host_adapter=host_c, poll_interval=0.01
        )
        assert st_c["failed_count"] == 1
        rest_rejected = False
        try:
            runner.dispatch(seal_c, mode="rest", max_in_flight=4, host_adapter=host_c, poll_interval=0.01)
        except ValueError as exc:
            assert "first-two" in str(exc)
            rest_rejected = True
        assert rest_rejected

        return {
            "state": "passed",
            "scenario_a_first_two_then_rest": {
                "first_two_state": st_first["state"],
                "rest_state": st_rest["state"],
                "completed_count": st_rest["completed_count"],
                "peak_in_flight": host_a2.peak_in_flight,
                "group_clock_preserved": True,
                "open_findings_treated_as_complete": True,
            },
            "scenario_b_two_failure_early_stop": {
                "stop_reason": st_stop["stop_reason"],
                "started_count": len(host_b.started_order),
                "completed_in_flight_count": st_stop["completed_count"],
                "failed_count": st_stop["failed_count"],
                "undispatched_halted_count": len(st_stop["undispatched_total"]),
                "in_flight_drained": st_stop["in_flight"] == [],
            },
            "scenario_c_rest_blocked_on_first_two_failure": {
                "rest_rejected": rest_rejected,
            },
            "real_supplier_requests": 0,
            "network_attempts": list(NETWORK_ATTEMPTS),
        }
    finally:
        for d in (seal_a, seal_b, seal_c):
            host_dir = BAK / f"company-profile-6hb-b2-6hj-{d.name.removeprefix('company-profile-6hj-')}"
            shutil.rmtree(d, ignore_errors=True)
            shutil.rmtree(host_dir, ignore_errors=True)


def main() -> int:
    runner.verify_environment()
    sys.addaudithook(offline_audit_hook)
    logging.basicConfig(level=logging.WARNING)
    started = time.monotonic()

    work_root = Path(tempfile.mkdtemp(prefix="company-profile-6hj-b-work-", dir=BAK))
    os.chmod(work_root, 0o700)
    try:
        p1 = proof_1_real_wire_capture(work_root)
        p2 = proof_2_full_controlled_run_with_id_collision(work_root)
        p3 = proof_3_hosted_runner_concurrency_and_early_stop()
    finally:
        shutil.rmtree(work_root, ignore_errors=True)

    proof = {
        "schema_version": "company_profile_6hj_readiness_proof.v1",
        "card": "6.HJ2",
        "state": "all_three_offline_readiness_proofs_passed",
        "verified_at": time.time(),
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "real_supplier_requests": 0,
        "network_attempts": NETWORK_ATTEMPTS,
        "owner_code_sha256": {
            "research/company_profile/task_entry.py": runner.sha256_file(REPO / "research/company_profile/task_entry.py"),
            "research/company_profile/operations.py": runner.sha256_file(REPO / "research/company_profile/operations.py"),
            "research/company_profile/workpaper_llm.py": runner.sha256_file(REPO / "research/company_profile/workpaper_llm.py"),
            "research/company_profile/workpaper_review.py": runner.sha256_file(REPO / "research/company_profile/workpaper_review.py"),
            "research/company_profile/workpaper_semantic_policy.py": runner.sha256_file(
                REPO / "research/company_profile/workpaper_semantic_policy.py"
            ),
            "research/company_profile/reads.py": runner.sha256_file(REPO / "research/company_profile/reads.py"),
        },
        "proof_1_real_asset_wire_capture": p1,
        "proof_2_controlled_full_run_id_collision": p2,
        "proof_3_hosted_concurrency_early_stop": p3,
    }
    out_path = HERE / "readiness-proof.json"
    out_path.write_text(json.dumps(proof, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "state": proof["state"],
                "elapsed_seconds": proof["elapsed_seconds"],
                "proof_1": p1["state"],
                "proof_2": p2["state"],
                "proof_3": p3["state"],
                "allocated_local_id": p2["allocated_review_local_id"],
                "real_supplier_requests": 0,
                "network_attempts": NETWORK_ATTEMPTS,
                "readiness_proof_sha256": runner.sha256_file(out_path),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
