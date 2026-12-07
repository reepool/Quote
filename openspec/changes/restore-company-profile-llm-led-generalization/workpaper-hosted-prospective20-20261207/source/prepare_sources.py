"""6.HC B1: local identity/source preparation; JSON goes to stdout only.

Run with quote_dev_env.sh. Persist JSON with apply_patch. Never load model
responses or reference answers; original17 reference bodies are hashed only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import types
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("/home/python/Quote")
HERE = Path(__file__).resolve().parent
CHANGE = HERE.parent.parent
GZ = CHANGE / "workpaper-v19-prospective20-20261207"
NEW = ["603197.SH", "002028.SZ", "920035.BJ"]
INSURANCE = [
    "601628.SH",
    "601336.SH",
    "601319.SH",
    "601318.SH",
    "601601.SH",
    "000627.SZ",
]

# Spawned parser workers must also avoid research.__init__ application imports.
sys.path.insert(0, str(ROOT))
package = types.ModuleType("research")
package.__path__ = [str(ROOT / "research")]
sys.modules["research"] = package


def offline(event, args):
    if event in {
        "socket.getaddrinfo",
        "socket.connect",
        "socket.connect_ex",
        "socket.sendto",
    }:
        raise PermissionError("6.HC B1 forbids network")
    if event == "open" and isinstance(args[0], (str, bytes)):
        path = Path(os.fsdecode(args[0])).resolve()
        flags = args[2] if len(args) > 2 and isinstance(args[2], int) else 0
        if (
            path.name.endswith(".part")
            and flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT)
            and (
                not path.is_relative_to(ROOT / "data/QuoteBak")
                or not any(
                    part.startswith("company-profile-6hc-b1-") for part in path.parts
                )
            )
        ):
            raise PermissionError(
                f"Parser staging outside owned temporary root: {path}"
            )


sys.addaudithook(offline)


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def ref(path):
    return {"path": str(path), "sha256": sha(path)}


def connect(name):
    conn = sqlite3.connect((ROOT / "data" / name).as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def rows(conn, sql, args=()):
    return [dict(row) for row in conn.execute(sql, args)]


def base_ids():
    ids = read(GZ / "execution/final-status.json")["undispatched"]
    assert len(ids) == len(set(ids)) == 17
    assert not set(ids) & {"002020.SZ", "002025.SZ", "603040.SH"}
    return ids


def baseline():
    protected = [
        ROOT / "config/13_llm.json",
        GZ / "execution/final-status.json",
        GZ / "source/cohort.json",
        GZ / "source/qualification.json",
        GZ / "source/cache-index.json",
        GZ / "reference-freeze.json",
        CHANGE / "workpaper-hosted-saved-follow-up-20261207/execution/closeout.json",
    ]
    protected += [
        ROOT / "docs/development" / name
        for name in [
            "company_profile_product_and_industry_semantic_requirements.md",
            "company_profile_acceptance_program.md",
            "company_profile_delivery_plan.md",
            "ab_role_development_workflow.md",
        ]
    ]
    closeout = read(protected[6])
    roots = [row["root"] for row in closeout["cleanup"]]
    assert all(not Path(p).exists() for p in roots), "HB own runtime still exists"
    return {
        "started_at": datetime.now(timezone.utc).isoformat(),
        "git_status": subprocess.check_output(
            ["git", "status", "--short", "--branch"], cwd=ROOT, text=True
        ),
        "git_head": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip(),
        "protected": [ref(p) for p in protected],
        "hb_roots_absent": roots,
        "network_calls": 0,
        "llm_calls": 0,
        "dispatches": 0,
    }


def qualify():
    ids = base_ids() + NEW + INSURANCE
    prior = read(GZ / "source/qualification.json")
    history = Path(prior["historical_index"]["path"])
    old = read(history)
    aliases = {}
    with connect("quotes.db") as quotes:
        for code in ids:
            aliases[code] = rows(
                quotes,
                "SELECT instrument_id,canonical_instrument_id,parser_version "
                "FROM instrument_master_metadata WHERE instrument_id=? OR canonical_instrument_id=?",
                (code, code),
            )
    tokens = {
        code: sorted({code, *[x["instrument_id"] for x in aliases[code]]})
        for code in ids
    }
    token_owner = {token: code for code, items in tokens.items() for token in items}
    pattern = '"(?:' + "|".join(re.escape(x) for x in token_owner) + ')"'
    command = [
        "rg",
        "--only-matching",
        "--with-filename",
        "--no-line-number",
        "--threads",
        "4",
        "--hidden",
        "--no-ignore",
        pattern,
        "openspec",
        "data/research",
        "data/checkpoints",
        "-g",
        "*.json",
        "-g",
        "*.jsonl",
        "-g",
        "!**/wires/**",
        "-g",
        "!**/raw/**",
        "-g",
        "!**/raw20/**",
        "-g",
        "!**/responses/**",
        "-g",
        "!**/*response*.json",
        "-g",
        "!**/workpaper-hosted-prospective20-20261207/**",
    ]
    scan = subprocess.run(
        command, cwd=ROOT, text=True, capture_output=True, check=False
    )
    if scan.returncode not in (0, 1) or scan.stderr:
        raise RuntimeError(scan.stderr)
    matches = {code: set() for code in ids}
    for line in scan.stdout.splitlines():
        path, token = line.rsplit(":", 1)
        matches[token_owner[token.strip('"')]].add(path)
    checks = {}
    with connect("research.db") as research:
        for code in ids:
            identity_rows = {}
            for table, columns, condition in [
                (
                    "business_profile_work_items",
                    "work_id,instrument_id,stage,status,attempt_count,checkpoint_path",
                    " AND attempt_count>0",
                ),
                (
                    "business_profile_semantic_runs",
                    "run_id,instrument_id,source_document_id,status,started_at",
                    "",
                ),
                (
                    "business_profile_semantic_artifacts",
                    "artifact_id,instrument_id,source_document_id,document_hash,report_period,received_at",
                    "",
                ),
            ]:
                identity_rows[table] = rows(
                    research,
                    f"SELECT {columns} FROM {table} WHERE instrument_id IN ("
                    + ",".join("?" for _ in tokens[code])
                    + ")"
                    + condition,
                    tokens[code],
                )
            previous = prior["checks"][code]
            witnesses = [
                w
                for w in old["history"]["witnesses"]
                if set(w.get("instrument_ids", [])) & set(tokens[code])
            ]
            paths = sorted(matches[code])
            actual = [
                p
                for p in paths
                if p.startswith("data/research/")
                and "/company_profile_common_core.v1/bp-work-" in p
            ]
            uncertain = [p for p in paths if "/artifacts/stages/extract/" in p]
            if (
                witnesses
                or actual
                or any(identity_rows.values())
                or previous["status"] == "excluded_actual_profile_use_or_attempt"
            ):
                status = "excluded_actual_profile_use_or_attempt"
            elif uncertain or previous["status"].startswith("pending"):
                status = "pending_history_not_claimed_unseen"
            else:
                status = "eligible_under_checked_local_history"
            checks[code] = {
                "status": status,
                "aliases": aliases[code],
                "previous_status": previous["status"],
                "prior_actual_witness_count": len(witnesses),
                "prior_witness_metadata": witnesses[:1],
                "database_identity_queries": identity_rows,
                "actual_runtime_paths": actual,
                "unresolved_extract_paths": uncertain,
                "identity_match_count": len(paths),
                "identity_match_paths": paths[:8]
                if code not in INSURANCE
                else paths[:2],
                "all_identity_paths_sha256": hashlib.sha256(
                    "\n".join(paths).encode()
                ).hexdigest(),
                "semantic_responses_loaded": False,
                "manual_reference_answers_loaded": False,
                "prior_source_only_precedent": previous.get("source_only_precedent"),
            }
    return {
        "schema_version": "company_profile_6hc_qualification.v1",
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "inputs": [
            ref(GZ / "source/qualification.json"),
            ref(history),
            ref(GZ / "execution/final-status.json"),
        ],
        "scan_command": command,
        "scan_method": "Exact quoted identity/path output only; no semantic JSON deserialization.",
        "database_mode": "mode=ro; PRAGMA query_only=ON; no storage initialization",
        "checks": checks,
        "new_companies_scanned": NEW,
        "reserve_920046_not_scanned": True,
        "limits": [
            "Bounded registered local history, not unregistered external experiments.",
            "Source/ref preparation alone is not actual semantic use; unresolved history remains pending.",
            "Insurer status witnesses only; no insurer report text read.",
        ],
    }


def cohort():
    policy = read(HERE / "selection-policy.json")
    assert NEW == policy["manufacturing_priority"][:3]
    checks = read(HERE / "qualification.json")["checks"]
    ids = base_ids() + NEW
    assert all(
        checks[i]["status"] == "eligible_under_checked_local_history" for i in ids
    )
    old = {c["instrument_id"]: c for c in read(GZ / "source/cohort.json")["companies"]}
    companies = []
    with connect("research.db") as research, connect("quotes.db") as quotes:
        for code in ids:
            security = rows(
                quotes,
                "SELECT instrument_id,name,industry,status,is_active,delisted_date "
                "FROM instruments WHERE instrument_id=?",
                (code,),
            )[0]
            assert security["is_active"] and not security["delisted_date"]
            sources = rows(
                research,
                "SELECT e.asset_id,e.instrument_id,e.fiscal_year,e.report_period,"
                "e.announcement_id,e.attachment_id,e.version_id,e.content_hash,e.source,"
                "e.source_announcement_id,e.published_at,e.variant,e.is_full_report,e.decision_state,"
                "e.availability,e.visibility_state,b.canonical_path,b.content_length,b.integrity_status,"
                "b.signature_status,b.first_available_at FROM effective_annual_reports e "
                "JOIN official_document_blobs b ON b.content_hash=e.content_hash WHERE e.instrument_id=? "
                "AND e.fiscal_year=2025 AND e.document_family='annual_report' AND e.visibility_state='production'",
                (code,),
            )
            assert len(sources) == 1, (code, "effective version not unique")
            source = sources[0]
            assert source["availability"] == "local_valid" and source["is_full_report"]
            assert (
                source["integrity_status"] == "valid"
                and source["signature_status"] == "valid_pdf"
            )
            assert source["decision_state"] == "current"
            pdf = Path(source["canonical_path"])
            assert (
                sha(pdf) == source["content_hash"]
                and pdf.stat().st_size == source["content_length"]
            )
            observation = rows(
                research,
                "SELECT version_id,version_available_at,available_time_source,"
                "available_time_precision,retrieval_status,integrity_status,observed_at,content_hash "
                "FROM official_attachment_versions WHERE version_id=?",
                (source["version_id"],),
            )[0]
            assert observation["content_hash"] == source["content_hash"]
            cutoff = datetime.fromisoformat(policy["knowledge_cutoff"])
            assert datetime.fromisoformat(source["published_at"]) <= cutoff
            assert datetime.fromisoformat(observation["version_available_at"]) <= cutoff
            industry = rows(
                research,
                "SELECT taxonomy_system,taxonomy_version,industry_name,industry_level,"
                "sw_l1_code,sw_l1_name,sw_l2_name,data_as_of,row_hash FROM industry_memberships "
                "WHERE instrument_id=? ORDER BY industry_level",
                (code,),
            )
            previous = old.get(code)
            if previous:
                assert previous["document_version"] == source["content_hash"], (
                    code,
                    "GZ source changed",
                )
                reference = ref(GZ / "references" / (code + ".json"))
                reference["source_hash_unchanged"] = True
            else:
                assert "制造业" in security["industry"], (
                    code,
                    "not explicitly registered manufacturing",
                )
                reference = None
            c = {
                **security,
                "exchange": code.split(".")[1],
                "group": previous["group"] if previous else "manufacturing",
                "source_group": previous["source_group"]
                if previous
                else "manufacturing",
                "group_status": previous["group_status"]
                if previous
                else "registered_manufacturing_A_source_review_separate",
                "qualification_status": checks[code]["status"],
                "qualification_evidence": f"qualification.json#/checks/{code}",
                "source_pdf": str(pdf),
                "document_version": source["content_hash"],
                "pdf_sha256_verified": True,
                "source": source,
                "source_observation": observation,
                "industry_metadata": industry,
                "reused_independent_reference": reference,
                "existing_native_cache": previous.get("existing_native_cache", [])
                if previous
                else [],
                "origin": "GZ_exact_undispatched17"
                if previous
                else "frozen_manufacturing_reserve",
            }
            if previous and previous.get("financial_subtype"):
                c["financial_subtype"] = previous["financial_subtype"]
            companies.append(c)
    industries = sorted(
        {
            m["sw_l1_name"]
            for c in companies
            for m in c["industry_metadata"]
            if m["sw_l1_name"]
        }
    )
    counts = {
        "companies": len(companies),
        "groups": dict(Counter(c["group"] for c in companies)),
        "exchanges": dict(Counter(c["exchange"] for c in companies)),
        "sw_l1_count": len(industries),
        "sw_l1": industries,
        "financial_subtypes": dict(
            Counter(
                c["financial_subtype"] for c in companies if "financial_subtype" in c
            )
        ),
    }
    assert counts["groups"] == policy["quotas"]
    assert all(
        counts["exchanges"][e] >= n for e, n in policy["exchange_minimum"].items()
    )
    assert len(industries) >= policy["sw_l1_minimum"]
    return {
        "schema_version": "company_profile_6hc_source_cohort.v1",
        "state": "fixed20_metadata_source_ready_pending_A_reference_scope_and_dispatch_approval",
        "selection_locked": True,
        "replace_without_A_decision": False,
        "order": ids,
        "companies": companies,
        "counts": counts,
        "knowledge_cutoff": policy["knowledge_cutoff"],
        "selection_policy_sha256": sha(HERE / "selection-policy.json"),
        "qualification_sha256": sha(HERE / "qualification.json"),
        "base_authority": ref(GZ / "execution/final-status.json"),
        "base_order": base_ids(),
        "new_manufacturing_order": NEW,
        "remaining_reserve_order": ["920046.BJ"],
        "reference_freeze_authority": ref(GZ / "reference-freeze.json"),
        "formal_original_scope_ready": False,
        "dispatch_authorized": False,
        "limitations": [
            "2 banks/2 securities/0 insurance: explicit prospective financial scope approval required.",
            "New3 independent references belong to A; original17 reused by hash, never sent as model input.",
            "All semantic quality metrics unassessed; no actual20 dispatch authorization.",
        ],
    }


def caches(native_root=None):
    """Validate old native artifacts; generate missing new3 only with the owner.

    New compressed caches stay in an owned QuoteBak root for B2 seal consumption.
    No canonical cache, original PDF or database is modified.
    """
    from research.business_profile_pdf_artifacts import (
        BusinessProfilePdfArtifactExtractor,
        BusinessProfilePdfArtifactStore,
        ensure_archived_pdf_page_artifact,
    )

    class StagedStore(BusinessProfilePdfArtifactStore):
        def __init__(self, stage):
            self.stage = stage

        def artifact_path(self, source_pdf_path, **kwargs):
            canonical = super().artifact_path(source_pdf_path, **kwargs)
            return self.stage / canonical.parent.name / canonical.name

    assert Path(os.environ["TMPDIR"]) == ROOT / "data/QuoteBak"
    current = read(HERE / "cohort.json")
    old = read(GZ / "source/cache-index.json")
    extractor = BusinessProfilePdfArtifactExtractor(engine_profile="pdfium_native")
    parameters = extractor._parameter_hash(
        set(), ocr_mode="none", recovery_policy="native_first"
    )
    store = BusinessProfilePdfArtifactStore()
    scratch = Path(native_root).resolve() if native_root else None
    if scratch:
        assert scratch.parent == ROOT / "data/QuoteBak"
        assert scratch.name.startswith("company-profile-6hc-b1-") and scratch.is_dir()
        os.environ["QUOTE_DEV_LOG_DIR"] = str(scratch / "logs")
    assets = {}
    for company in current["companies"]:
        code = company["instrument_id"]
        generated = False
        if code not in NEW:
            original = old["assets"][code]
            path = Path(original["artifact_path"])
            assert sha(path) == original["artifact_sha256"], (
                code,
                "old native bytes changed",
            )
            assert original["content_hash"] == company["document_version"]
            assert original["owner_version"] == extractor.extractor_version
            assert original["parameter_hash"] == parameters
            reused = {"index": ref(GZ / "source/cache-index.json"), "entry": code}
        else:
            path = store.artifact_path(
                company["source_pdf"],
                source_content_hash=company["document_version"],
                extractor_version=extractor.extractor_version,
                parameter_hash=parameters,
            )
            reused = None
            if not path.is_file():
                if scratch is None:
                    scratch = Path(
                        tempfile.mkdtemp(prefix="company-profile-6hc-b1-native-")
                    )
                os.environ["QUOTE_DEV_LOG_DIR"] = str(scratch / "logs")
                staged_store = StagedStore(scratch)
                path = staged_store.artifact_path(
                    company["source_pdf"],
                    source_content_hash=company["document_version"],
                    extractor_version=extractor.extractor_version,
                    parameter_hash=parameters,
                )
                if not path.is_file():
                    result = ensure_archived_pdf_page_artifact(
                        {
                            "archive_path": company["source_pdf"],
                            "content_hash": company["document_version"],
                            "source_file_id": company["source"]["asset_id"],
                        },
                        extractor=extractor,
                        store=staged_store,
                        target_page_numbers=(),
                        ocr_mode="none",
                        recovery_policy="native_first",
                        cache_backend=None,
                        retry_failed_artifact=False,
                    )
                    path = Path(result["artifact_path"])
                    generated = True
        artifact = store.read_artifact(
            path,
            source_file_id=company["source"]["asset_id"],
            source_pdf_path=company["source_pdf"],
            expected_content_hash=company["document_version"],
            expected_extractor_version=extractor.extractor_version,
            expected_parameter_hash=parameters,
        )
        assert artifact.status != "parse_failed" and artifact.page_count > 0
        assert len(artifact.pages) == artifact.page_count
        assert not any(page.extraction_method == "ocr" for page in artifact.pages)
        assets[code] = {
            "instrument_id": code,
            "content_hash": company["document_version"],
            "source_pdf": company["source_pdf"],
            "source_asset_id": company["source"]["asset_id"],
            "artifact_path": str(path),
            "artifact_sha256": sha(path),
            "artifact_hash": artifact.artifact_hash,
            "owner_version": extractor.extractor_version,
            "parameter_hash": parameters,
            "engine_profile": "pdfium_native",
            "ocr_mode": "none",
            "status": artifact.status,
            "page_count": artifact.page_count,
            "parsed_page_inventory": len(artifact.pages),
            "native_text_pages": sum(
                p.native_text_status == "extracted" for p in artifact.pages
            ),
            "low_text_pages": artifact.low_text_pages,
            "ocr_required_pages": artifact.ocr_required_pages,
            "parser_diagnostics": [d.to_dict() for d in artifact.parser_diagnostics],
            "generated_this_run": generated,
            "generated_during_card": code in NEW
            and path.is_relative_to(ROOT / "data/QuoteBak"),
            "reused_authority": reused,
            "native_identity_hash_validated": True,
        }
    return {
        "schema_version": "company_profile_6hc_native_cache_index.v1",
        "state": "20_native_artifacts_validated",
        "input_cohort_sha256": sha(HERE / "cohort.json"),
        "order": current["order"],
        "assets": assets,
        "counts": {
            "validated": len(assets),
            "generated_new3_during_card": sum(
                x["generated_during_card"] for x in assets.values()
            ),
            "generated_this_validation": sum(
                x["generated_this_run"] for x in assets.values()
            ),
            "reused_original17": sum(
                x["reused_authority"] is not None for x in assets.values()
            ),
        },
        "network_calls": 0,
        "llm_calls": 0,
        "ocr_calls": 0,
        "database_writes": 0,
        "canonical_cache_writes": 0,
        "original_pdf_copies": 0,
        "extractor_source": ref(ROOT / "research/business_profile_pdf_artifacts.py"),
        "cleanup": {
            "temporary_root": str(scratch) if scratch else None,
            "retained_only": "Necessary original-owner compressed native artifacts; no PDF/DB copies.",
            "cleanup_when": "After B2/A verifies identical cache hashes in the private seal, or card cancellation.",
            "owner": "6.HC B1",
            "not_a_semantic_cache": True,
        },
        "limitations": [
            "Native identity/page inventory is not table/TOC or semantic quality acceptance.",
            "Original parser diagnostics/low-text pages retained; no OCR or new parser.",
            "Task-owned new caches require B2 private seal consumption; canonical store untouched.",
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["baseline", "qualify", "cohort", "cache"])
    parser.add_argument(
        "--native-root",
        help="Validate/reuse this card-owned native cache root without re-parsing.",
    )
    args = parser.parse_args()
    action = args.action
    result = (
        caches(args.native_root)
        if action == "cache"
        else {"baseline": baseline, "qualify": qualify, "cohort": cohort}[action]()
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
