"""Read local source metadata and emit an apply_patch; never write business data.

Run through scripts/quote_dev_env.sh. The default operation emits candidate20.json
to stdout as an apply_patch, for explicit persistence with the apply_patch tool.
It reads no model response, reference body, source text or PDF semantic content.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("/home/python/Quote")
HERE = Path(__file__).resolve().parent


def digest(path: Path) -> str:
    """Hash source bytes without interpreting document content."""
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def connection(name: str) -> sqlite3.Connection:
    """Open an existing SQLite database strictly read-only."""
    conn = sqlite3.connect((ROOT / "data" / name).as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def emit(filename: str, value: object) -> None:
    """Emit a patch, refusing to overwrite an existing frozen artifact."""
    target = HERE / filename
    if target.exists():
        raise FileExistsError(target)
    body = json.dumps(value, ensure_ascii=False, indent=2) + "\n"
    print("*** Begin Patch")
    print(f"*** Add File: {target}")
    print("".join("+" + line + "\n" for line in body.splitlines()), end="")
    print("*** End Patch")


def candidates(choices: dict | None = None) -> dict:
    policy = json.loads((HERE / "selection-policy.json").read_text())
    prior = {}
    if choices is not None:
        prior = {c["instrument_id"]: c for c in json.loads((HERE / "candidate20.json").read_text())["companies"]}
    companies = []
    with connection("research.db") as research, connection("quotes.db") as quotes:
        for group, priorities in policy["priority"].items():
            for instrument_id in (choices or policy["priority"])[group][: policy["quotas"][group]]:
                if instrument_id in prior:
                    companies.append(dict(prior[instrument_id]))
                    continue
                security = dict(quotes.execute(
                    "SELECT instrument_id,name,exchange,industry,status,is_active,delisted_date "
                    "FROM instruments WHERE instrument_id=?", (instrument_id,)
                ).fetchone())
                row = research.execute(
                    "SELECT e.asset_id,e.instrument_id,e.fiscal_year,e.report_period,"
                    "e.announcement_id,e.attachment_id,e.version_id,e.content_hash,e.source,"
                    "e.source_announcement_id,e.published_at,e.variant,e.is_full_report,"
                    "e.decision_state,e.availability,e.visibility_state,b.canonical_path,"
                    "b.content_length,b.integrity_status,b.signature_status,b.first_available_at "
                    "FROM effective_annual_reports e JOIN official_document_blobs b "
                    "ON b.content_hash=e.content_hash WHERE e.instrument_id=? "
                    "AND e.fiscal_year=2025 AND e.document_family='annual_report' "
                    "AND e.visibility_state='production' ORDER BY e.published_at DESC LIMIT 1",
                    (instrument_id,),
                ).fetchone()
                if row is None:
                    raise ValueError(f"No effective annual source: {instrument_id}")
                source = dict(row)
                pdf = Path(source["canonical_path"])
                actual_hash = digest(pdf)
                if actual_hash != source["content_hash"]:
                    raise ValueError(f"PDF hash mismatch: {instrument_id}")
                if not (source["is_full_report"] and source["availability"] == "local_valid"
                        and source["integrity_status"] == "valid"
                        and source["signature_status"] == "valid_pdf"):
                    raise ValueError(f"Invalid source: {instrument_id}")
                industries = [dict(r) for r in research.execute(
                    "SELECT taxonomy_system,taxonomy_version,industry_name,industry_level,"
                    "sw_l1_code,sw_l1_name,sw_l2_name,data_as_of,row_hash "
                    "FROM industry_memberships WHERE instrument_id=? ORDER BY industry_level",
                    (instrument_id,),
                )]
                native = []
                derived = pdf.parent / "derived"
                if derived.exists():
                    for path in sorted(derived.glob(f"*/{actual_hash}_*.json.gz")):
                        if "pdfium_recovery" in path.parent.name or "native" in path.parent.name:
                            native.append({"path": str(path), "sha256": digest(path),
                                           "owner_version": path.parent.name})
                companies.append({
                    **security, "group": group, "group_status": "planning_only_A_source_confirmation_pending",
                    "exchange": instrument_id.split(".")[1],
                    "qualification_status": "candidate_history_checks_pending",
                    "source_pdf": str(pdf), "document_version": actual_hash,
                    "pdf_sha256_verified": True, "source": source,
                    "industry_metadata": industries, "existing_native_cache": native,
                    "native_absent_action": "A can read PDF; no parsing authorized in B1",
                })
    return {
        "schema_version": "company_profile_6gz_candidate20.v1",
        "state": "candidate_suggestion_not_final_unseen_cohort",
        "prepared_at": datetime.now(timezone.utc).isoformat(),
        "knowledge_cutoff": policy["knowledge_cutoff"],
        "selection_policy_sha256": digest(HERE / "selection-policy.json"),
        "order": [c["instrument_id"] for c in companies], "companies": companies,
        "counts": {"companies": len(companies),
                   "groups": dict(Counter(c["group"] for c in companies)),
                   "exchanges": dict(Counter(c["exchange"] for c in companies)),
                   "pdf_hash_verified": len(companies),
                   "existing_native": sum(bool(c["existing_native_cache"]) for c in companies)},
        "limitations": ["History qualification evidence pending; no final unseen claim.",
                         "Financial suggestions: two banks/two securities; insurance coverage NOT met.",
                         "Multiple-business planning assignments need A original-source confirmation.",
                         "No model, network, business execution, commit or production authorization."],
    }


def qualification() -> dict:
    """Project identity metadata only; never deserialize semantic runtime outputs."""
    policy = json.loads((HERE / "selection-policy.json").read_text())
    ids = [i for group in policy["priority"].values() for i in group]
    ids += policy["insurance_check_priority"]
    old_path = ROOT / "openspec/changes/restore-company-profile-llm-led-generalization/workpaper-independent-core-prospective20-plan-20261130/b-qualification.json"
    old = json.loads(old_path.read_text())  # Existing metadata-only qualification registry.
    pattern = '"(' + '|'.join(re.escape(i) for i in ids) + ')"'
    command = ["rg", "--only-matching", "--with-filename", "--no-line-number",
               "--threads", "4", "--hidden", "--no-ignore", pattern,
               "openspec", "data/research", "data/checkpoints", "-g", "*.json",
               "-g", "!**/wires/**", "-g", "!**/raw/**", "-g", "!**/raw20/**",
               "-g", "!**/workpaper-v19-prospective20-20261207/**"]
    result = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, check=False)
    if result.returncode not in (0, 1) or result.stderr:
        raise RuntimeError(result.stderr)
    matches: dict[str, set[str]] = {i: set() for i in ids}
    for line in result.stdout.splitlines():
        path, quoted_id = line.rsplit(":", 1)
        matches[quoted_id.strip('"')].add(path)
    ea = ROOT / "openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s2-confirmation-result-20261119"
    ea_dispatch = subprocess.run(
        ["rg", "--only-matching", '--regexp', '"instrument_id"\\s*:\\s*"[0-9]{6}\\.(SH|SZ|BJ)"',
         str(ea / "group-execution.json")], text=True, capture_output=True, check=True)
    ea_started = sorted(set(re.findall(r'\d{6}\.(?:SH|SZ|BJ)', ea_dispatch.stdout)))
    api_check = json.loads((ea / "api-check.json").read_text())  # HTTP status metadata only.
    checks = {}
    with connection("research.db") as research, connection("quotes.db") as quotes:
        for i in ids:
            witnesses = [w for w in old["history"]["witnesses"] if i in w.get("instrument_ids", [])]
            db = {}
            for table, columns, condition in [
                ("business_profile_work_items", "work_id,instrument_id,stage,status,attempt_count,checkpoint_path", " AND attempt_count>0"),
                ("business_profile_semantic_runs", "run_id,instrument_id,source_document_id,status,started_at", ""),
                ("business_profile_semantic_artifacts", "artifact_id,instrument_id,source_document_id,document_hash,report_period,received_at", ""),
            ]:
                db[table] = [dict(r) for r in research.execute(
                    f"SELECT {columns} FROM {table} WHERE instrument_id=?{condition}", (i,))]
            paths = sorted(matches[i])
            actual = [p for p in paths if p.startswith("data/research/") and "/company_profile_common_core.v1/bp-work-" in p]
            uncertain = [p for p in paths if "/artifacts/stages/extract/" in p]
            special = None
            if i in {"000027.SZ", "000090.SZ"}:
                special = {
                    "classification": "6EA_prepared_but_not_dispatched",
                    "authority": "A decision in this 6.GZ session, citing the existing GU15 unstarted precedent; not a new human-user clarification about 000027/000090.",
                    "dispatch_identity_path": str(ea / "group-execution.json"),
                    "dispatch_identity_sha256": digest(ea / "group-execution.json"),
                    "executed_identity_count": len(ea_started),
                    "present_in_executed_identities": i in ea_started,
                    "api_status_evidence": api_check["detail_statuses"],
                    "api_evidence_path": str(ea / "api-check.json"),
                    "api_evidence_sha256": digest(ea / "api-check.json"),
                    "source_reference_not_automatic_seen": True,
                }
                if i in ea_started:
                    raise ValueError(f"Unexpected actual EA dispatch: {i}")
            previously_qualified = next((x for x in old["evaluated_candidates"] if x["instrument_id"] == i), None)
            if witnesses or actual or any(db.values()):
                state = "excluded_actual_profile_use_or_attempt"
            elif uncertain:
                state = "pending_historical_extract_provenance_not_claimed_unseen"
            else:
                state = "eligible_under_checked_history"
            security = quotes.execute(
                "SELECT instrument_id,name,status,is_active,listed_date,delisted_date,source_symbol FROM instruments WHERE instrument_id=?", (i,)
            ).fetchone()
            aliases = [dict(r) for r in quotes.execute(
                "SELECT instrument_id,canonical_instrument_id,parser_version FROM instrument_master_metadata "
                "WHERE instrument_id=? OR canonical_instrument_id=?", (i, i))]
            source = research.execute(
                "SELECT asset_id,instrument_id,fiscal_year,content_hash,availability,is_full_report,visibility_state "
                "FROM effective_annual_reports WHERE instrument_id=? AND fiscal_year=2025 "
                "AND document_family='annual_report' AND visibility_state='production'", (i,)
            ).fetchone()
            checks[i] = {
                "status": state, "security": dict(security) if security else None,
                "alias_registry": aliases, "prior_actual_witness_count": len(witnesses),
                "prior_actual_witnesses": witnesses[:3],
                "database_identity_queries": db,
                "identity_match_count": len(paths),
                "identity_match_paths": [{"path": p, "sha256": digest(ROOT / p)} for p in (paths[:3] if i in policy["insurance_check_priority"] else paths)],
                "actual_runtime_paths": actual, "unresolved_extract_paths": uncertain,
                "source_only_precedent": special,
                "prior_metadata_qualification": previously_qualified,
                "effective_2025_asset_metadata": dict(source) if source else None,
                "semantic_output_loaded": False,
            }
    return {
        "schema_version": "company_profile_6gz_qualification.v1",
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "historical_index": {"path": str(old_path), "sha256": digest(old_path),
                             "actual_company_count": len({i for w in old["history"]["witnesses"] for i in w.get("instrument_ids", [])})},
        "identity_refresh_command": command,
        "identity_refresh_method": "rg emits exact quoted identity and path only; no runtime JSON deserialization, model response, source text, reference body or answer field inspection.",
        "database_mode": "SQLite file URI mode=ro; PRAGMA query_only=ON; identity/status columns only",
        "limitations": ["Existing extract stage without proven zero-model provenance remains pending and is not eligible by absence of response inspection.",
                         "A applies the existing 6.GR/GU source-only/unstarted precedent in this session; this is not a new human-user clarification. Actual use/attempt/tuning remains excluded.",
                         "This is a bounded local metadata audit, not a claim about unregistered external experiments."],
        "checks": checks,
    }


def cohort() -> dict:
    """Freeze the first qualified entries in each predeclared priority list."""
    policy = json.loads((HERE / "selection-policy.json").read_text())
    evidence = json.loads((HERE / "qualification.json").read_text())
    choices = {}
    for group, priorities in policy["priority"].items():
        eligible = []
        for i in priorities:
            check = evidence["checks"][i]
            security, asset = check["security"], check["effective_2025_asset_metadata"]
            if (check["status"] == "eligible_under_checked_history" and security
                    and security["is_active"] and not security["delisted_date"]
                    and asset and asset["availability"] == "local_valid" and asset["is_full_report"]):
                eligible.append(i)
        if len(eligible) < policy["quotas"][group]:
            raise ValueError(f"Insufficient eligible candidates: {group}")
        choices[group] = eligible[:policy["quotas"][group]]
    result = candidates(choices)
    for company in result["companies"]:
        i = company["instrument_id"]
        company["source_group"] = company["group"]
        if company["group"] == "multiple_businesses":
            company["group"] = "mixed"
        company["qualification_status"] = "eligible_under_checked_local_metadata"
        company["qualification_evidence"] = f"qualification.json#/checks/{i}"
        if company["group"] == "manufacturing":
            company["group_status"] = "A_confirmed_from_original_PDF_in_this_session"
        if i in {"920020.BJ", "920029.BJ"}:
            company["A_source_classification_note"] = (
                "A session clarification: design/sales with outsourced manufacturing; retained in manufacturing product-operation class."
                if i == "920020.BJ" else
                "A session clarification: intelligent metering equipment and software services; retained in manufacturing."
            )
        if company["group"] == "financial":
            company["financial_subtype"] = "bank" if i in {"600919.SH", "601229.SH"} else "securities"
    with connection("research.db") as research:
        for company in result["companies"]:
            company["source_observation"] = dict(research.execute(
                "SELECT version_id,version_available_at,available_time_source,"
                "available_time_precision,retrieval_status,integrity_status,"
                "observed_at,content_hash FROM official_attachment_versions WHERE version_id=?",
                (company["source"]["version_id"],),
            ).fetchone())
    result.update({
        "schema_version": "company_profile_6gz_source_cohort.v1",
        "state": "fixed_metadata_cohort_insurance_scope_decision_required",
        "selection_locked": True,
        "replace_without_A_decision": False,
        "formal_original_scope_ready": False,
        "model_input_ready": False,
        "native_preparation_state": {
            "existing_hash_checked": result["counts"]["existing_native"],
            "missing_at_B1_snapshot": 20 - result["counts"]["existing_native"],
            "parser_executed_by_B1": False,
            "state": "not_ready_pending_engineering_native_generation",
            "scope_reason": "B1 is metadata-only and can write only source/; shared derived cache writes belong to engineering in this same card.",
        },
        "scope_decision": {
            "by": "A in this session",
            "selection_accepted_for": "independent source reference preparation",
            "insurance_coverage": 0,
            "original_insurance_S2_requirement_met": False,
            "future_authorization_requirement": "Explicitly declare a prospective bank/securities-only financial scope in the concrete authorization question; do not claim original insurance-inclusive S2 pass.",
        },
        "qualification_sha256": digest(HERE / "qualification.json"),
        "group_mapping": {"multiple_businesses": "mixed"},
        "candidate20_superseded": "candidate20.json is the preserved early suggestion, not the final run list. Use this cohort and cohort.md.",
        "pre_freeze_replacements": [
            {"excluded": "002649.SZ", "replacement": "600368.SH", "reason": "Historical extract provenance unresolved; unknown is not declared unseen.", "reserve_priority": 1},
            {"excluded": "600138.SH", "replacement": "002707.SZ", "reason": "Actual historical 6.GF/GE runtime use and tokens; excluded by company identity.", "reserve_priority": 2},
        ],
        "remaining_reserve_order": {
            ("mixed" if g == "multiple_businesses" else g): [
                i for i in priorities if i not in choices[g]
                and evidence["checks"][i]["status"] == "eligible_under_checked_history"
                and evidence["checks"][i]["security"]
                and evidence["checks"][i]["security"]["is_active"]
                and evidence["checks"][i]["effective_2025_asset_metadata"]
                and evidence["checks"][i]["effective_2025_asset_metadata"]["availability"] == "local_valid"
            ] for g, priorities in policy["priority"].items()
        },
        "limitations": [
            "Insurance requirement NOT satisfied: all five locally registered current insurers have actual profile history; delisted 000627 has no effective local 2025 annual asset. A/user scope decision required; no original-scope pass claimed.",
            "Mixed assignments remain planning categories for A original-source confirmation. Original source_group metadata retained with multiple_businesses -> mixed mapping.",
            "A retained source-only 000027/000090 by applying the existing GU unstarted precedent, not a new human-user clarification: EA actual 15 dispatched identities exclude both, old HTTP status 404, no current identity query use/attempt witness.",
            "First-20 source/native hashes are reused from candidate20 verification; newly selected reserves are checked from source bytes now. Native cache absence does not block PDF reading.",
            "No model, network, business execution, commit or production authorization; all quality metrics remain unevaluated.",
        ],
    })
    result["counts"]["groups"] = dict(Counter(c["group"] for c in result["companies"]))
    industries = sorted({m["sw_l1_name"] for c in result["companies"]
                         for m in c["industry_metadata"] if m["sw_l1_name"]})
    result["counts"].update({"sw_l1_count": len(industries), "sw_l1": industries,
                              "financial_subtypes": {"bank": 2, "securities": 2, "insurance": 0},
                              "eligible_under_checked_history": len(result["companies"])})
    return result


if __name__ == "__main__":
    if sys.argv[1:] == ["qualify"]:
        emit("qualification.json", qualification())
    elif not sys.argv[1:]:
        emit("candidate20.json", candidates())
    elif sys.argv[1:] == ["cohort"]:
        emit("cohort.json", cohort())
    else:
        raise SystemExit("Usage: prepare_sources.py [qualify|cohort]")
