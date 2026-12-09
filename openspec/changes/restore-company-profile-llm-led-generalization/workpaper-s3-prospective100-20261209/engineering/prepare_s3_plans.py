"""6.HL1 offline generator for 100 company_profile_task_plan.v2 (v5 metric policy) planned task files.

Run via:
  bash /home/python/Quote/scripts/quote_dev_env.sh \
    /home/python/miniconda3/envs/Quote/bin/python prepare_s3_plans.py

Reads source/cohort.json, source/cache-index.json, and config/13_llm.json (read-only),
validates all 100 plans through research.company_profile.task_entry.CompanyProfileTaskPlan
and hosted_batch_runner.REQUIRED_POLICIES, and writes plans/<instrument_id>.planned.json
plus plans/index.json. Never creates authorized plans, never touches network, never calls any LLM.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import types
from datetime import datetime, timezone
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
NETWORK_ATTEMPTS: list[str] = []

KNOWLEDGE_CUTOFF = "2026-12-09"
SECTION_GUIDE_VERSION = "company_profile_section_guide.2026-12-06.focused-review.v11"
WORKPAPER_REVIEW_POLICY = "company_profile_workpaper_review.v19.focused-source-review"
SEMANTIC_BOUNDARY_POLICY = "company_profile_semantic_boundary.v2"
METRIC_FORMAT_POLICY = "source_metric_unparsed_value_null.v5.exact-decimal-and-unit-spelling"
REVIEW_OWNER_BINDING_POLICY = "unique_existing_fact_id_and_review_local_additions.v2"
FOCUSED_REVIEW_SHARD_SIZE = 10

COMPANY_BUDGET: dict[str, Any] = {
    "seconds": 18000.0,
    "tokens": 15000000,
    "physical_requests": 35,
    "recoveries": 8,
    "logical_seconds": 2700.0,
    "priced_cost_cny": "10",
    "billing_mode": "development_unpriced",
    "max_per_logical_request": 1,
}

GROUP_BUDGET: dict[str, Any] = {
    "companies": 100,
    "seconds": 108000,
    "tokens": 1500000000,
    "physical_requests": 3500,
    "recoveries": 800,
    "max_in_flight": 10,
    "wave1_max_in_flight": 8,
    "wave1_gate_size": 8,
    "launch_stagger_seconds": 5.0,
    "successor_paid_entries": 0,
    "unpriced_total": "unknown",
}


def offline_audit_hook(event: str, _args: Any) -> None:
    if event in {"socket.getaddrinfo", "socket.connect", "socket.connect_ex", "socket.sendto"}:
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError(f"6.HL1 plan preparation forbids network: {event}")


def verify_environment() -> None:
    for key in ("TMPDIR", "TMP", "TEMP", "SQLITE_TMPDIR"):
        if Path(os.environ.get(key, "")).resolve() != BAK.resolve():
            raise RuntimeError(f"Source scripts/quote_dev_env.sh before execution ({key} mismatch)")


def sha256_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def bootstrap_minimal_packages() -> None:
    if str(REPO) not in sys.path:
        sys.path.insert(0, str(REPO))
    if str(RUNNER_DIR) not in sys.path:
        sys.path.insert(0, str(RUNNER_DIR))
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


def main() -> None:
    verify_environment()
    sys.addaudithook(offline_audit_hook)
    os.environ["QUOTE_DEV_LOG_DIR"] = str(BAK / "logs")
    bootstrap_minimal_packages()

    import hosted_batch_runner as runner

    from research.company_profile.task_entry import (
        CompanyProfileTaskPlan,
        _validate_route_snapshot,
        logical_route_snapshot,
    )
    from research.company_profile.workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY
    from research.company_profile.workpaper_llm import (
        FOCUSED_REVIEW_SECTION_GUIDE_VERSION,
    )
    from research.company_profile.workpaper_metric_format import (
        EXACT_DECIMAL_METRIC_FORMAT_POLICY,
    )
    from research.company_profile.workpaper_review import REVIEW_LOCAL_ADDITIONS_POLICY
    from research.company_profile.workpaper_semantic_policy import (
        SEMANTIC_BOUNDARY_POLICY as OWNER_SEMANTIC_POLICY,
    )
    from utils.llm.models import LlmConfig

    policy_bundle: dict[str, Any] = {
        "section_guide_version": SECTION_GUIDE_VERSION,
        "workpaper_review_policy": WORKPAPER_REVIEW_POLICY,
        "workpaper_semantic_boundary_policy": SEMANTIC_BOUNDARY_POLICY,
        "workpaper_metric_format_policy": METRIC_FORMAT_POLICY,
        "review_owner_binding_policy": REVIEW_OWNER_BINDING_POLICY,
        "focused_review_shard_size": FOCUSED_REVIEW_SHARD_SIZE,
        "subject_scope_limits": True,
        "source_gap_follow_up": True,
        "high_output_compact_mode": True,
    }

    # Verify policy constants against authoritative repo owners and hosted_batch_runner
    if SECTION_GUIDE_VERSION != FOCUSED_REVIEW_SECTION_GUIDE_VERSION:
        raise ValueError("SECTION_GUIDE_VERSION drift vs workpaper_llm")
    if WORKPAPER_REVIEW_POLICY != WORKPAPER_FOCUSED_REVIEW_POLICY:
        raise ValueError("WORKPAPER_REVIEW_POLICY drift vs workpaper")
    if SEMANTIC_BOUNDARY_POLICY != OWNER_SEMANTIC_POLICY:
        raise ValueError("SEMANTIC_BOUNDARY_POLICY drift vs workpaper_semantic_policy")
    if METRIC_FORMAT_POLICY != EXACT_DECIMAL_METRIC_FORMAT_POLICY:
        raise ValueError("METRIC_FORMAT_POLICY drift vs workpaper_metric_format")
    if REVIEW_OWNER_BINDING_POLICY != REVIEW_LOCAL_ADDITIONS_POLICY:
        raise ValueError("REVIEW_OWNER_BINDING_POLICY drift vs workpaper_review")
    if policy_bundle != runner.REQUIRED_POLICIES:
        raise ValueError("policy_bundle differs from hosted_batch_runner.REQUIRED_POLICIES")
    if COMPANY_BUDGET != runner.COMPANY_BUDGET:
        raise ValueError("COMPANY_BUDGET differs from hosted_batch_runner.COMPANY_BUDGET")

    cohort_path = CARD / "source/cohort.json"
    cache_path = CARD / "source/cache-index.json"
    llm_cfg_path = REPO / "config/13_llm.json"
    cohort = json.loads(cohort_path.read_text(encoding="utf-8"))
    cache = json.loads(cache_path.read_text(encoding="utf-8"))
    llm_raw = json.loads(llm_cfg_path.read_text(encoding="utf-8"))
    llm_config = LlmConfig.from_mapping(llm_raw["llm"])

    cohort_sha = sha256_file(cohort_path)
    cache_sha = sha256_file(cache_path)
    llm_sha = sha256_file(llm_cfg_path)
    if cache["input_cohort_sha256"] != cohort_sha:
        raise ValueError("cache-index.json does not match cohort.json SHA256")
    if len(cohort["companies"]) != 100 or len(set(cohort["order"])) != 100:
        raise ValueError("Expected exact 100 distinct companies in cohort.json")

    extract_snap = logical_route_snapshot(
        llm_config, "semantic_extraction", member_timeout_envelope=True
    )
    review_snap = logical_route_snapshot(
        llm_config, "workpaper_review", member_timeout_envelope=True
    )

    plans_dir = CARD / "plans"
    plans_dir.mkdir(parents=True, exist_ok=True)
    plan_rows: list[dict[str, Any]] = []
    companies_by_id = {c["instrument_id"]: c for c in cohort["companies"]}

    for code in cohort["order"]:
        company = companies_by_id[code]
        native = cache["assets"][code]
        if native["source_content_hash"] != company["document_version"]:
            raise ValueError(f"Native cache source_content_hash mismatch for {code}")
        if native["source_asset_id"] != company["asset_id"]:
            raise ValueError(f"Native cache source_asset_id mismatch for {code}")
        if sha256_file(Path(company["source_pdf"])) != company["document_version"]:
            raise ValueError(f"Source PDF SHA256 drift for {code}")

        planned_root = BAK / "company-profile-6hl-planned" / code
        raw_plan: dict[str, Any] = {
            "schema_version": "company_profile_task_plan.v2",
            "run_id": f"6hl-s3-{code}",
            "authorization_status": "planned",
            "approval_reference": "",
            "action": "run",
            "instrument_ids": [code],
            "document_versions": {code: company["document_version"]},
            "knowledge_cutoff": KNOWLEDGE_CUTOFF,
            "output_root": str(planned_root / "output"),
            "checkpoint_root": str(planned_root / "checkpoints"),
            "extract": extract_snap,
            "review": review_snap,
            "budget": COMPANY_BUDGET,
            **policy_bundle,
        }
        typed = CompanyProfileTaskPlan.model_validate_json(json.dumps(raw_plan))
        _validate_route_snapshot(llm_config, typed.extract)
        _validate_route_snapshot(llm_config, typed.review)
        dumped = typed.model_dump(mode="json")

        for k, v in runner.REQUIRED_POLICIES.items():
            if dumped.get(k) != v:
                raise ValueError(f"Policy mismatch on {k} for {code}")
        if dumped["budget"] != runner.COMPANY_BUDGET:
            raise ValueError(f"Budget mismatch for {code}")
        if typed.authorization_status != "planned" or typed.approval_reference:
            raise ValueError(f"Plan must remain unapproved planned: {code}")

        out_file = plans_dir / f"{code}.planned.json"
        out_file.write_text(json.dumps(dumped, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        if CompanyProfileTaskPlan.model_validate_json(out_file.read_text(encoding="utf-8")) != typed:
            raise ValueError(f"Typed round-trip mismatch for {code}")

        plan_rows.append(
            {
                "instrument_id": code,
                "name": company["name"],
                "group": company["group"],
                "exchange": company["exchange"],
                "asset_id": company["asset_id"],
                "report_id": company["report_id"],
                "source_pdf": company["source_pdf"],
                "document_version": company["document_version"],
                "path": out_file.name,
                "sha256": sha256_file(out_file),
                "authorization_status": "planned",
                "approval_reference": None,
            }
        )

    index_payload = {
        "schema_version": "company_profile_6hl_plans_index.v1",
        "card": "6.HL1",
        "state": "planned_not_authorized",
        "prepared_at": datetime.now(timezone.utc).isoformat(),
        "knowledge_cutoff": KNOWLEDGE_CUTOFF,
        "cohort_path": str(cohort_path.relative_to(CARD)),
        "cohort_sha256": cohort_sha,
        "cache_index_path": str(cache_path.relative_to(CARD)),
        "cache_index_sha256": cache_sha,
        "shared_llm_config": {
            "path": "config/13_llm.json",
            "sha256": llm_sha,
            "extract_route": extract_snap,
            "review_route": review_snap,
        },
        "policy_bundle": policy_bundle,
        "company_budget": COMPANY_BUDGET,
        "group_budget": GROUP_BUDGET,
        "plans": plan_rows,
        "authorized_plans_created": 0,
        "network_attempts": NETWORK_ATTEMPTS,
        "model_calls": 0,
    }
    index_path = plans_dir / "index.json"
    index_path.write_text(
        json.dumps(index_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(
        json.dumps(
            {
                "state": "s3_plans_generated",
                "plan_count": len(plan_rows),
                "plans_index_path": str(index_path),
                "plans_index_sha256": sha256_file(index_path),
                "workpaper_metric_format_policy": METRIC_FORMAT_POLICY,
                "extract_route_fingerprint": extract_snap["route_fingerprint"],
                "review_route_fingerprint": review_snap["route_fingerprint"],
                "network_attempts": NETWORK_ATTEMPTS,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
