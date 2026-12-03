"""Isolated, supervised execution of the frozen B1 report through the existing owner.

The binding is a reviewed local artifact, never a production configuration. Offline
mode uses an empty inventory transport and cannot supply business answers. Real
mode requires a separate A authorization referencing the exact binding digest.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any


G2_AUTHORIZATION = "company_profile_g2.2026-10-20"
S16_AUTHORIZATION = "company_profile_s16_core.2026-10-30"
S17_AUTHORIZATION = "company_profile_s17_continue.2026-10-31"
S19_AUTHORIZATION = "company_profile_s19_core.2026-10-31"
S20_AUTHORIZATION = "company_profile_s20_draft.2026-10-31"
S21_AUTHORIZATION = "company_profile_s21_closeout.2026-10-31"
S22_AUTHORIZATION = "company_profile_s22_core.2026-10-31"
S23_AUTHORIZATION = "company_profile_s23_chapter.2026-11-01"
S27_OFFLINE_DIAGNOSTIC = "company_profile_s27_offline_diagnostic.2026-11-01"
S28_OBSERVATION = "company_profile_s28_observation.2026-11-01"
S30_OBSERVATION = "company_profile_s30_observation.2026-11-02"
S31_COVERAGE = "company_profile_s31_coverage.2026-11-03"
S32_REGRESSION = "company_profile_s32_regression.2026-11-03"
S35_OBSERVATION = "company_profile_s35_observation.2026-11-04"
S38_OBSERVATION = "company_profile_s38_observation.2026-11-05"
S41_OBSERVATION = "company_profile_s41_observation.2026-11-06"
CORE_OBSERVATION = "company_profile_core_observation.2026-11-08"
POST_CLOSURE_OBSERVATION = "company_profile_post_closure_observation.2026-11-10"
ANCHOR_ALIGNED_OBSERVATION = "company_profile_anchor_aligned_observation.2026-11-10"
READABLE_SOURCE_OBSERVATION = "company_profile_readable_source_observation.2026-11-11"
SAMPLE_PREVIEW = "company_profile_sample_preview.2026-11-11"


def assert_post_closure_observation(binding: dict, elapsed: int) -> bool:
    """One fresh 600103 anchor run. Saved semantics and other companies stay closed."""
    if any(
        binding.get(key)
        for key in (
            "navigation_query",
            "continuation_checkpoint",
            "accepted_navigation_query",
            "accepted_source_query",
            "accepted_draft_query",
            "reused_page_map_query",
            "verification_history_queries",
            "saved_source_draft",
            "company_task_state",
            "continuation_budget",
        )
    ):
        raise ValueError("post-closure observation refuses saved semantics")
    if str((binding.get("asset") or {}).get("instrument_id") or "") != "600103.SH":
        raise ValueError("post-closure observation is only 600103.SH")
    if (
        binding.get("reading_strategy") != "direct_core_v1"
        or not binding.get("chapter_select")
        or binding.get("source_reference") != "anchor_v1"
        or binding.get("task_route_labels") != ["deepseek:deepseek-flash"]
        or not binding.get("task_route_first_only")
    ):
        raise ValueError(
            "post-closure observation sends only the reviewed deepseek anchor entry"
        )
    return (
        0 < elapsed <= 900
        and int(binding.get("max_tokens") or 0) <= 120_000
        and int(binding.get("max_physical_requests") or 0) <= 16
        and int(binding.get("max_recoveries") or 0) <= 2
    )


def assert_anchor_aligned_observation(binding: dict, elapsed: int) -> bool:
    """One fresh 600103 run after the anchor contract was aligned."""
    if any(
        binding.get(key)
        for key in (
            "navigation_query",
            "continuation_checkpoint",
            "accepted_navigation_query",
            "accepted_source_query",
            "accepted_draft_query",
            "reused_page_map_query",
            "verification_history_queries",
            "saved_source_draft",
            "company_task_state",
            "continuation_budget",
        )
    ):
        raise ValueError("anchor-aligned observation refuses saved semantics")
    if str((binding.get("asset") or {}).get("instrument_id") or "") != "600103.SH":
        raise ValueError("anchor-aligned observation is only 600103.SH")
    if (
        binding.get("reading_strategy") != "direct_core_v1"
        or not binding.get("chapter_select")
        or binding.get("source_reference") != "anchor_v1"
        or binding.get("task_route_labels") != ["deepseek:deepseek-flash"]
        or not binding.get("task_route_first_only")
    ):
        raise ValueError(
            "anchor-aligned observation sends only the reviewed deepseek anchor entry"
        )
    return (
        0 < elapsed <= 900
        and int(binding.get("max_tokens") or 0) <= 120_000
        and int(binding.get("max_physical_requests") or 0) <= 16
        and int(binding.get("max_recoveries") or 0) <= 2
    )


def assert_readable_source_observation(binding: dict, elapsed: int) -> bool:
    """The same fresh 600103 limits, after the readable-source presentation."""
    try:
        return assert_anchor_aligned_observation(binding, elapsed)
    except ValueError as exc:
        raise ValueError(str(exc).replace("anchor-aligned", "readable-source")) from None


def assert_sample_preview(binding: dict, elapsed: int) -> bool:
    """One fresh company draft. Saved semantics and extra companies stay closed."""
    if any(
        binding.get(key)
        for key in (
            "navigation_query",
            "continuation_checkpoint",
            "accepted_navigation_query",
            "accepted_source_query",
            "accepted_draft_query",
            "reused_page_map_query",
            "verification_history_queries",
            "saved_source_draft",
            "company_task_state",
            "continuation_budget",
        )
    ):
        raise ValueError("sample preview refuses saved semantics")
    instrument = str((binding.get("asset") or {}).get("instrument_id") or "")
    if instrument not in {"600103.SH", "600000.SH", "600104.SH"}:
        raise ValueError("sample preview is only the three named companies")
    if (
        binding.get("reading_strategy") != "direct_core_v1"
        or not binding.get("chapter_select")
        or binding.get("source_reference") != "anchor_v1"
        or binding.get("sample_preview") != "company_v1"
        or binding.get("task_route_labels") != ["deepseek:deepseek-flash"]
        or not binding.get("task_route_first_only")
    ):
        raise ValueError("sample preview sends only the reviewed deepseek draft entry")
    return (
        0 < elapsed <= 600
        and int(binding.get("max_tokens") or 0) <= 60_000
        and int(binding.get("max_physical_requests") or 0) <= 6
        and int(binding.get("max_recoveries") or 0) <= 1
    )


def company_window_limits(binding: dict, state: dict | None) -> tuple[int, int]:
    """Return this window's ledger and request cap inside the company total."""
    if binding.get("run_authorization") != G2_AUTHORIZATION:
        raise ValueError("g2_authorization_required")
    state = state or {}
    if int(state.get("windows_used") or 0) >= 2:
        raise ValueError("g2_company_window_cap")
    charged = int(state.get("charged_tokens") or 0)
    used_requests = int(state.get("physical_requests") or 0)
    tokens = min(120_000, 240_000 - charged)
    requests = min(16, 32 - used_requests)
    if tokens <= 0 or requests <= 0:
        raise ValueError("g2_company_budget_exhausted")
    return tokens, requests


def logical_recovery_count(attempts) -> int:
    """Count logical requests that used a second physical send."""
    counts: dict[str, int] = {}
    for item in attempts or []:
        logical = str(item.get("logical_request_id") or item.get("request_id") or "")
        if not logical:
            continue
        counts[logical] = counts.get(logical, 0) + 1
    return sum(1 for count in counts.values() if count >= 2)


def load_company_task(path: Path | None) -> dict:
    if path is None or not path.is_file():
        return {
            "charged_tokens": 0,
            "physical_requests": 0,
            "recoveries": 0,
            "windows_used": 0,
            "completed_pages": [],
            "carried_claims": [],
            "attempts": [],
        }
    return json.loads(path.read_text())


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def refuse_layered_semantic_continuation(binding: dict) -> None:
    """A new reading starts from the report. Old semantic receipts are not inputs."""
    if binding.get("reading_strategy") in {"layered_v3", "direct_core_v1"} and (
        binding.get("navigation_query") or binding.get("continuation_checkpoint")
    ):
        raise ValueError("layered_v3_refuses_semantic_continuation")


def preflight_partial(binding: dict) -> dict:
    """Refuse a partial entry before it consumes an attempt marker."""
    import gzip

    from research.company_profile.models import ReportIdentity
    from research.company_profile.reading_budget import (
        partial_slice_plan,
        reused_map_receipts,
    )
    from research.company_profile.report_interpretation import (
        COMPACT_REPORT_PROMPT,
        compact_processing_identity,
    )

    source = json.loads(Path(binding["navigation_source_receipt"]).read_text())
    query = json.loads(Path(binding["navigation_query"]).read_text())
    checkpoint = json.loads(
        gzip.decompress(Path(binding["navigation_checkpoint"]).read_bytes())
    )
    pages = tuple(
        {
            "page": int(page["page"]),
            "text": str(page.get("text") or ""),
            "readable": bool(str(page.get("text") or "").strip()),
        }
        for page in checkpoint["pages"]
    )
    hashes = {
        str(page["page"]): hashlib.sha256(page["text"].encode()).hexdigest()
        for page in pages
    }
    if hashes != source["page_text_sha256"]:
        raise ValueError("navigation_checkpoint_does_not_match_source_receipt")
    _, selected = reused_map_receipts(
        query["profiles"][0]["three_views"]["call_receipts"],
        prompt_version=COMPACT_REPORT_PROMPT,
        page_count=len(pages),
    )
    report = ReportIdentity.model_validate(
        checkpoint["report_interpretation"]["report"]
    )
    plan = partial_slice_plan(
        pages,
        sorted(selected),
        report=report,
        identity=compact_processing_identity(discovery_scope="page_map"),
        ledger_units=int(binding["max_tokens"]),
        explicit_span=binding.get("diagnostic_span"),
    )
    if plan["total_units"] > int(binding["max_tokens"]):
        raise ValueError("partial_plan_exceeds_ledger")
    if 4 > int(binding["max_physical_requests"]):
        raise ValueError("partial_plan_exceeds_request_cap")
    return plan


def assert_f1_candidate_window(binding: dict) -> None:
    """The thirteenth-candidate continuation opens only with the F1 authorization."""
    if not binding.get("accepted_candidate_query"):
        return
    if binding.get("run_authorization") != "company_profile_f1.2026-10-20":
        raise ValueError("f1_authorization_required")
    if (
        int(binding.get("max_tokens") or 0) > 90_000
        or int(binding.get("max_physical_requests") or 0) > 13
        or int(binding.get("max_elapsed_seconds") or 0) > 900
    ):
        raise ValueError("f1 window exceeds its card")


def load_saved_source_discovery(binding: dict) -> list:
    """Reuse one saved full-text source discovery. It is not a draft or a verdict."""
    query = json.loads(Path(binding["accepted_source_query"]).read_text())
    profile = query["profiles"][0]
    if profile["report"].get("document_version") != binding["asset"]["content_hash"]:
        raise ValueError("reused_source_discovery_mismatch")
    receipts = []
    count = 0
    for item in profile["three_views"]["call_receipts"]:
        if item.get("status") != "success" or item.get("purpose") != "source_inventory":
            continue
        if item.get("source_scope") == "page_map":
            continue
        payload = item.get("response_payload") or {}
        if payload.get("claims"):
            raise ValueError("reused_source_contains_answers")
        conditions = payload.get("source_conditions") or []
        count += len(conditions)
        receipts.append(item)
    expected = binding.get("expected_source_conditions")
    if not receipts or (expected is not None and count != int(expected)):
        raise ValueError("reused_source_conditions_do_not_match")
    return receipts


def _claim_scope(claim: dict) -> tuple:
    """Text, quotes, subject headings and record dependencies. A pass dies when any changes."""
    quotes = tuple(
        sorted(
            (
                int((evidence or {}).get("page") or 0),
                str(((evidence or {}).get("anchor") or {}).get("bounded_quote") or ""),
                str((evidence or {}).get("section_title") or ""),
            )
            for evidence in claim.get("evidence") or []
        )
    )
    dependencies = tuple(sorted(str(item) for item in claim.get("supporting_record_ids") or []))
    return (str(claim.get("answer") or ""), quotes, dependencies)


def _history_claim_events(path: Path) -> list[dict]:
    """Every claim check in file order, including a requested claim that got no check."""
    query = json.loads(path.read_text())
    profile = query["profiles"][0]
    current = {}
    for view in (profile.get("three_views") or {}).get("views", {}).values():
        for claim in view.get("claims") or []:
            current[claim.get("claim_id")] = claim
    events = []
    for item in (profile.get("three_views") or {}).get("call_receipts") or []:
        if item.get("purpose") != "verify_views" or item.get("status") not in {None, "success"}:
            continue
        if item.get("carried_verification"):
            continue
        payload = item.get("response_payload") or {}
        sent = {
            claim.get("claim_id"): claim
            for claim in payload.get("claims") or []
            if claim.get("claim_id")
        }
        for target in item.get("request_targets") or []:
            if target.get("target_type") == "claim" and target.get("target_id"):
                sent.setdefault(target["target_id"], target)
        returned = {}
        for check in payload.get("checks") or []:
            if check.get("target_type") != "claim" or not check.get("target_id"):
                continue
            returned.setdefault(check["target_id"], check)
        for target in [*sent, *[key for key in returned if key not in sent]]:
            body = sent.get(target) or current.get(target)
            requested = target in sent or any(
                item.get("target_id") == target and item.get("target_type") == "claim"
                for item in item.get("request_targets") or []
            )
            if not requested and target not in returned:
                continue
            if not body:
                continue
            if target not in returned and not requested:
                continue
            check = returned.get(target)
            if check is None and requested and (sent or item.get("request_targets")):
                check = {
                    "target_type": "claim",
                    "target_id": target,
                    "status": "missing",
                    "explanation": "requested claim returned no check",
                }
            if check is None:
                continue
            events.append({"target": target, "scope": _claim_scope(body), "check": check})
    return events


def load_saved_draft(binding: dict) -> dict:
    """Load the latest draft and the last effective check for an unchanged claim.

    A stored review_state is not a pass. A later block, unclear result, missing
    check, retraction, or a change of subject, period text or record dependency
    removes the older pass. An untouched claim keeps its last pass.
    """
    latest = Path(binding["accepted_draft_query"])
    query = json.loads(latest.read_text())
    profile = query["profiles"][0]
    if profile["report"].get("document_version") != binding["asset"]["content_hash"]:
        raise ValueError("reused_draft_source_mismatch")
    claims = []
    seen_ids = set()
    for view in (profile.get("three_views") or {}).get("views", {}).values():
        for claim in view.get("claims") or []:
            if claim.get("claim_id") in seen_ids:
                continue
            seen_ids.add(claim.get("claim_id"))
            claims.append({key: value for key, value in claim.items() if key != "review_state"})
    if not claims:
        raise ValueError("reused_draft_has_no_claims")
    history = [Path(item) for item in binding.get("verification_history_queries") or []]
    if latest not in history:
        history.append(latest)
    retract = set(binding.get("retract_claim_ids") or ())
    events: dict[str, list[dict]] = {}
    for path in history:
        for event in _history_claim_events(path):
            events.setdefault(event["target"], []).append(event)
    checks = []
    valid_ids = set()
    for claim in claims:
        target = claim.get("claim_id")
        if target in retract:
            continue
        if claim.get("status") != "observed" or claim.get("limitation") in {
            "pending_verification",
            "claim_or_dependency_not_verified",
            "evidence_not_located",
            "retracted_pending_correction",
            "subject_scope_omitted",
        }:
            continue
        scope = _claim_scope(claim)
        matched = [event for event in events.get(target) or [] if event["scope"] == scope]
        if not matched or matched[-1]["check"].get("status") != "pass":
            continue
        valid_ids.add(target)
        checks.append(matched[-1]["check"])
    verify_receipts = []
    seen_requests = set()
    for path in history:
        history_query = json.loads(path.read_text())
        for item in (history_query["profiles"][0].get("three_views") or {}).get("call_receipts") or []:
            if item.get("purpose") != "verify_views" or item.get("carried_verification"):
                continue
            request_id = str(item.get("request_id") or "")
            if not request_id or request_id in seen_requests:
                continue
            seen_requests.add(request_id)
            verify_receipts.append(item)
    condition_state: dict[tuple, dict] = {}
    for path in history:
        query_history = json.loads(path.read_text())
        for item in (query_history["profiles"][0].get("three_views") or {}).get("call_receipts") or []:
            if item.get("purpose") != "verify_views" or item.get("carried_verification"):
                continue
            payload = item.get("response_payload") or {}
            returned = {
                check.get("target_id"): check
                for check in payload.get("checks") or []
                if check.get("target_type") == "condition" and check.get("target_id")
            }
            requested = [
                target.get("target_id")
                for target in item.get("request_targets") or []
                if target.get("target_type") == "condition" and target.get("target_id")
            ]
            for target_id in [*requested, *[key for key in returned if key not in requested]]:
                check = returned.get(target_id)
                if check is None and target_id in requested:
                    check = {
                        "target_type": "condition",
                        "target_id": target_id,
                        "status": "missing",
                    }
                if check is None:
                    continue
                marker = target_id
                condition_state[marker] = check
    for check in condition_state.values():
        status = check.get("status")
        if status == "pass" and check.get("covers_target_id") in valid_ids:
            checks.append(check)
        elif status in {"supplementary", "unclear", "block", "missing"}:
            checks.append(check)
    return {"claims": claims, "checks": checks, "verify_receipts": verify_receipts}


def load_thirteenth_candidates(binding: dict) -> list:
    """Reuse the thirteenth run's two body readings. They are not verified."""
    query = json.loads(Path(binding["accepted_candidate_query"]).read_text())
    profile = query["profiles"][0]
    if profile["report"].get("document_version") != binding["asset"]["content_hash"]:
        raise ValueError("reused_candidate_source_mismatch")
    receipts = [
        item
        for item in profile["three_views"]["call_receipts"]
        if item.get("status") == "success" and item.get("purpose") == "synthesize_views"
    ]
    expected = {
        (12, 13, 14, 15): 5,
        (16, 17, 18, 19, 20, 21): 7,
    }
    found = {}
    for item in receipts:
        pages = tuple(int(page) for page in item.get("source_pages") or [])
        payload = item.get("response_payload") or {}
        if payload.get("checks") or payload.get("source_conditions"):
            raise ValueError("reused_candidate_contains_verification")
        found[pages] = len(payload.get("claims") or [])
    if found != expected:
        raise ValueError("reused_candidates_do_not_match_thirteenth_run")
    return receipts


def load_twelfth_navigation(binding: dict) -> list:
    """Reuse only the twelfth run's two successful page maps. No old claims."""
    query = json.loads(Path(binding["accepted_navigation_query"]).read_text())
    profile = query["profiles"][0]
    if profile["report"].get("document_version") != binding["asset"]["content_hash"]:
        raise ValueError("reused_navigation_source_mismatch")
    receipts = [
        item
        for item in profile["three_views"]["call_receipts"]
        if item.get("status") == "success" and item.get("source_scope") == "page_map"
    ]
    ranges = []
    for item in receipts:
        pages = [int(page) for page in item.get("source_pages") or []]
        payload = item.get("response_payload") or {}
        if payload.get("claims") or payload.get("source_conditions"):
            raise ValueError("reused_navigation_contains_semantic_output")
        if not pages or pages != list(range(pages[0], pages[-1] + 1)):
            raise ValueError("reused_navigation_pages_not_contiguous")
        ranges.append((pages[0], pages[-1]))
    if ranges != [(1, 85), (86, 170)]:
        raise ValueError("reused_navigation_does_not_match_twelfth_run")
    return receipts


def _request_quote(item: dict, request: dict) -> tuple[str, int | None]:
    """Read a quote from either the compact catalog or a full evidence object."""
    catalog = request.get("evidence_catalog") or {}
    refs = item.get("evidence") or item.get("evidence_refs") or []
    if not refs:
        return "", None
    first = refs[0]
    if isinstance(first, str):
        body = catalog.get(first) or {}
        anchor = body.get("anchor") or {}
        quote = str(anchor.get("bounded_quote") or body.get("quote") or "")
        page = body.get("page")
        return quote, int(page) if isinstance(page, int) else None
    if isinstance(first, dict):
        anchor = first.get("anchor") or {}
        quote = str(first.get("quote") or anchor.get("bounded_quote") or "")
        page = first.get("page")
        return quote, int(page) if isinstance(page, int) else None
    return "", None


def _request_text(request: dict) -> str:
    """Text the request actually sent. A quote outside it is not support."""
    parts = [str(page.get("text") or "") for page in request.get("source_pages") or []]
    for body in (request.get("evidence_catalog") or {}).values():
        if not isinstance(body, dict):
            continue
        anchor = body.get("anchor") or {}
        parts.append(str(anchor.get("bounded_quote") or body.get("quote") or ""))
    return "\n".join(parts)


def _fixed_object(objects, condition_id: str):
    for item in objects:
        if str(item.get("condition_id") or "") == condition_id:
            return item
        if condition_id.endswith(":" + str(item.get("condition_id") or "")):
            return item
    return None


def _fixed_core_reply(request: dict, binding: dict) -> dict:
    """Return only the supplied fixed objects whose quotes are in this request.

    A nonempty quote is not a pass. An answer that is not one of the fixed
    objects stays unclear.
    """
    objects = list(binding.get("fixed_core_objects") or [])
    omit = str(binding.get("fixed_core_omit") or "")
    mode = str(binding.get("fixed_core_mode") or "deliver")
    result = {
        "schema_version": "company_profile_report_response.v3",
        "request_id": request["request_id"],
        "purpose": request["purpose"],
    }
    pages = [
        page
        for page in request.get("source_pages") or []
        if page.get("readable", True) and str(page.get("text") or "").strip()
    ]
    sent = _request_text(request)

    def present(item) -> bool:
        quote = str(item.get("quote") or "")
        answer = str(item.get("answer") or "")
        return bool(quote and answer and quote in sent)

    def usable(item) -> bool:
        if not present(item):
            return False
        if omit and str(item.get("condition_id") or "") == omit:
            return False
        return True

    if request["purpose"] == "source_inventory" and request.get("source_scope") == "page_map":
        present = {int(page["page"]) for page in pages}
        wanted = [
            int(item["page"])
            for item in objects
            if int(item.get("page") or 0) in present
        ]
        if mode == "unread":
            wanted.extend(
                int(page["page"]) for page in pages if int(page["page"]) not in wanted
            )
        result["requested_pages"] = list(dict.fromkeys(wanted))[:24]
        return result
    if request["purpose"] == "source_inventory":
        conditions = []
        for item in objects:
            if not present(item):
                continue
            conditions.append(
                {
                    "condition_id": item["condition_id"],
                    "dimension": item["dimension"],
                    "description": str(item.get("answer") or item["condition_id"]),
                    "major": True,
                    "statement_status": "current",
                    "evidence": [{"page": int(item["page"]), "quote": item["quote"]}],
                }
            )
        sent_pages = {int(page["page"]) for page in pages}
        follow = [
            int(item["page"])
            for item in objects
            if int(item.get("page") or 0) not in sent_pages
        ]
        result["requested_pages"] = list(dict.fromkeys(follow))[:4]
        result["source_conditions"] = conditions
        return result
    if request["purpose"] == "synthesize_views":
        claims = []
        for item in request.get("source_conditions") or []:
            condition_id = str(item.get("condition_id") or "")
            obj = _fixed_object(objects, condition_id)
            if obj is None or not usable(obj):
                continue
            quote, page_no = _request_quote(item, request)
            if quote != obj["quote"]:
                continue
            claims.append(
                {
                    "claim_id": "fixed-" + str(obj["condition_id"]).replace(":", "-"),
                    "dimension": obj["dimension"],
                    "status": "observed",
                    "answer": obj["answer"],
                    "condition_ids": [obj["condition_id"]],
                    "supporting_record_ids": [],
                    "evidence": [{"page": int(page_no or obj["page"]), "quote": obj["quote"]}],
                }
            )
        result["claims"] = claims
        return result
    checks = []
    claims = request.get("claims") or []
    supported_ids = set()
    for claim in claims:
        quote, _page = _request_quote(claim, request)
        answer = str(claim.get("answer") or "")
        matched = next(
            (
                item
                for item in objects
                if item.get("answer") == answer and item.get("quote") == quote and usable(item)
            ),
            None,
        )
        ok = matched is not None and quote in sent
        if ok:
            supported_ids.add(claim.get("claim_id"))
        checks.append(
            {
                "target_type": "claim",
                "target_id": claim.get("claim_id"),
                "status": "pass" if ok else "unclear",
                "explanation": "只接受固定对象里、且本请求原文包含的答案。",
                "covers_target_type": "claim",
                "covers_target_id": claim.get("claim_id"),
            }
        )
    for item in request.get("source_conditions") or []:
        condition_id = str(item.get("condition_id") or "")
        obj = _fixed_object(objects, condition_id)
        claim_id = None
        if obj is not None and usable(obj):
            claim_id = "fixed-" + str(obj["condition_id"]).replace(":", "-")
            if claim_id not in {claim.get("claim_id") for claim in claims}:
                claim_id = next(
                    (
                        claim.get("claim_id")
                        for claim in claims
                        if str(claim.get("answer") or "") == obj.get("answer")
                        and claim.get("claim_id") in supported_ids
                    ),
                    None,
                )
        ok = claim_id is not None and claim_id in supported_ids
        check = {
            "target_type": "condition",
            "target_id": condition_id,
            "status": "pass" if ok else "unclear",
            "explanation": "只接受固定对象里、且本请求原文包含的答案。",
        }
        if ok:
            check["covers_target_type"] = "claim"
            check["covers_target_id"] = claim_id
        checks.append(check)
    result["checks"] = checks
    return result


def preflight_direct_core(binding: dict) -> dict:
    """Admit the first chapter package with the same reservation the send uses."""
    import gzip

    from research.company_profile.direct_reading import first_package_plan
    from research.company_profile.models import ReportIdentity
    from research.company_profile.report_interpretation import (
        direct_core_processing_identity,
    )

    checkpoint = json.loads(
        gzip.decompress(Path(binding["navigation_checkpoint"]).read_bytes())
    )
    source = json.loads(Path(binding["navigation_source_receipt"]).read_text())
    pages = tuple(
        {
            "page": int(page["page"]),
            "text": str(page.get("text") or ""),
            "readable": bool(str(page.get("text") or "").strip()),
        }
        for page in checkpoint["pages"]
    )
    hashes = {
        str(page["page"]): hashlib.sha256(page["text"].encode()).hexdigest()
        for page in pages
    }
    if hashes != source["page_text_sha256"]:
        raise ValueError("navigation_checkpoint_does_not_match_source_receipt")
    report = ReportIdentity.model_validate(
        checkpoint.get("report") or checkpoint["report_interpretation"]["report"]
    )
    identity = direct_core_processing_identity()
    return first_package_plan(
        pages,
        report,
        identity,
        ledger=int(binding["max_tokens"]),
        reservation_limit=int(binding.get("request_reservation_limit", 24_000)),
    )


def preflight_layered(binding: dict) -> dict:
    """Admit a layered run without summing every unread footnote."""
    import gzip

    from research.company_profile.contracts import ReportSemanticRequestV3
    from research.company_profile.models import ReportIdentity
    from research.company_profile.reading_budget import request_reservation
    from research.company_profile.report_interpretation import (
        fits_card_reservation,
        fits_development_payload,
        layered_processing_identity,
        pack_fitting_batches,
        page_map,
    )

    checkpoint = json.loads(
        gzip.decompress(Path(binding["navigation_checkpoint"]).read_bytes())
    )
    source = json.loads(Path(binding["navigation_source_receipt"]).read_text())
    pages = tuple(
        {
            "page": int(page["page"]),
            "text": str(page.get("text") or ""),
            "readable": bool(str(page.get("text") or "").strip()),
        }
        for page in checkpoint["pages"]
    )
    hashes = {
        str(page["page"]): hashlib.sha256(page["text"].encode()).hexdigest()
        for page in pages
    }
    if hashes != source["page_text_sha256"]:
        raise ValueError("navigation_checkpoint_does_not_match_source_receipt")
    raw_report = checkpoint.get("report") or checkpoint["report_interpretation"]["report"]
    report = ReportIdentity.model_validate(raw_report)
    identity = layered_processing_identity()
    batches = pack_fitting_batches(
        page_map(pages),
        lambda batch: fits_development_payload(
            batch,
            purpose="source_inventory",
            source_scope="page_map",
            report=report,
            identity=identity,
            max_output_tokens=1000,
        ),
    )
    if not batches or len(batches) > 12:
        raise ValueError("layered_navigation_does_not_fit_request_cap")
    reservations = []
    for batch in batches:
        reservations.append(
            request_reservation(
                ReportSemanticRequestV3(
                    request_id="layered-preflight",
                    purpose="source_inventory",
                    report=report,
                    processing_identity=identity,
                    source_pages=tuple(batch),
                    source_scope="page_map",
                    max_output_tokens=1000,
                    timeout_seconds=30,
                )
            )
        )
    if binding.get("navigation_query"):
        from research.company_profile.reading_budget import reused_map_receipts
        from research.company_profile.report_interpretation import COMPACT_REPORT_PROMPT

        query = json.loads(Path(binding["navigation_query"]).read_text())
        _accepted, selected = reused_map_receipts(
            query["profiles"][0]["three_views"]["call_receipts"],
            prompt_version=COMPACT_REPORT_PROMPT,
            page_count=len(pages),
        )
        limit = int(binding.get("request_reservation_limit", 24_000))
        selected_pages = [
            {
                "page": page["page"],
                "readable": True,
                "text": page["text"],
                "offset": 0,
                "body_scope": "full_page",
            }
            for page in pages
            if int(page["page"]) in selected
        ]
        body_batches = pack_fitting_batches(
            selected_pages,
            lambda batch: fits_card_reservation(
                batch,
                reservation_limit=limit,
                purpose="source_inventory",
                source_scope="full_context",
                report=report,
                identity=identity,
                max_output_tokens=2500,
            ),
            split_mode="boundary",
        )
        body_units = [
            request_reservation(
                ReportSemanticRequestV3(
                    request_id="layered-body-preflight",
                    purpose="source_inventory",
                    report=report,
                    processing_identity=identity,
                    source_pages=tuple(batch),
                    source_scope="full_context",
                    max_output_tokens=2500,
                    timeout_seconds=30,
                )
            )
            for batch in body_batches
        ]
        if any(units > limit for units in body_units):
            raise ValueError("layered_body_request_exceeds_card_reservation")
        return {
            "navigation_reused": True,
            "selected_pages": len(selected_pages),
            "body_batches": len(body_batches),
            "body_units": body_units,
            "content_request_cap": int(binding["max_physical_requests"]),
            "recovery_requests": int(binding.get("max_recoveries", 4)),
        }
    if max(reservations) > int(binding["max_tokens"]):
        raise ValueError("layered_navigation_request_exceeds_ledger")
    return {
        "navigation_batches": len(batches),
        "navigation_units": reservations,
        "content_request_cap": int(binding.get("max_physical_requests", 16)),
        "recovery_requests": int(binding.get("max_recoveries", 4)),
    }


def deliver_saved_profile(run_root: Path, instrument_id: str) -> None:
    """Query and export the last published profile without another semantic run."""
    try:
        from research.company_profile.reads import CompanyProfileReadService

        service = CompanyProfileReadService(run_root / "output")
        query = service.query((instrument_id,))
        export = service.export((instrument_id,), run_root / "export")
        write_json(run_root / "query.json", query)
        write_json(run_root / "export.json", export)
        reloaded = CompanyProfileReadService(run_root / "output").query((instrument_id,))
        write_json(
            run_root / "delivery.json",
            {
                "delivered": query.get("delivered"),
                "query_export_equal": query.get("profiles") == export.get("profiles"),
                "reload_equal": query.get("profiles") == reloaded.get("profiles"),
            },
        )
    except Exception as exc:  # noqa: BLE001 - delivery must not hide the timeout
        write_json(
            run_root / "delivery.json",
            {"delivered": 0, "error_type": type(exc).__name__, "error": str(exc)[:500]},
        )


def finish_worker(run_root: Path, worker) -> dict:
    """Persist the entry receipt even when the worker raises, then re-raise."""
    try:
        result = worker()
    except Exception as exc:
        write_json(
            run_root / "entry-result.json",
            {
                "status": "failed",
                "error_type": type(exc).__name__,
                "error": str(exc)[:500],
            },
        )
        raise
    write_json(run_root / "entry-result.json", result)
    return result


def supervise(command: list[str], *, deadline: float, log_path: Path) -> int:
    """Bound synchronous parsing/DB work and kill owned workers on entry timeout."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("entry deadline exhausted before child startup")
    with log_path.open("x", encoding="utf-8") as log:
        process = subprocess.Popen(
            command, stdout=log, stderr=log, start_new_session=True
        )
        try:
            return process.wait(timeout=max(0, deadline - time.monotonic()))
        except BaseException:
            # Kill the entire owned process group, including any parsing helpers.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
            raise


def validate_binding(
    binding: dict, *, real: bool, authorization: dict, binding_hash: str
) -> None:
    """Fail before constructing a real client when review material is incomplete."""
    for name, expected in binding["file_hashes"].items():
        if digest(Path(name)) != expected:
            raise ValueError(f"frozen execution file changed: {name}")
    assert_f1_candidate_window(binding)
    asset = binding["asset"]
    if digest(Path(asset["archive_path"])) != asset["content_hash"]:
        raise ValueError("frozen PDF hash mismatch")
    elapsed = binding["max_elapsed_seconds"]
    auth = binding.get("run_authorization")
    if auth == "company_profile_s1_regression.2026-10-26":
        allowed = (
            0 < elapsed <= 7200
            and int(binding.get("max_tokens") or 0) <= 1_200_000
            and int(binding.get("max_physical_requests") or 0) <= 96
        )
    elif auth == "company_profile_b2_core_closeout.2026-10-25":
        allowed = (
            0 < elapsed <= 27000
            and int(binding.get("max_tokens") or 0) <= 5_400_000
            and int(binding.get("max_physical_requests") or 0) <= 208
        )
    elif auth == "company_profile_b2_cross_industry.2026-10-23":
        allowed = (
            0 < elapsed <= 14400
            and int(binding.get("max_tokens") or 0) <= 3_600_000
            and int(binding.get("max_physical_requests") or 0) <= 160
        )
    elif auth == "company_profile_fulltext_core.2026-10-22":
        allowed = (
            0 < elapsed <= 3600
            and int(binding.get("max_tokens") or 0) <= 1_200_000
            and int(binding.get("max_physical_requests") or 0) <= 36
        )
    elif auth == "company_profile_company_evidence.2026-10-22":
        allowed = 0 < elapsed <= 2400
    elif auth == "company_profile_company_core.2026-10-21":
        allowed = 0 < elapsed <= 2400
    elif auth == "company_profile_repair.2026-10-21":
        allowed = 0 < elapsed <= 1314
    elif auth == "company_profile_f1.2026-10-20":
        allowed = 0 < elapsed <= 900
    elif auth == "company_profile_e2.2026-10-20":
        allowed = 0 < elapsed <= 1200
    elif auth == "company_profile_e1.2026-10-20":
        allowed = 0 < elapsed <= 900 or 1200 < elapsed <= 1800
    elif auth == S16_AUTHORIZATION:
        allowed = (
            0 < elapsed <= 1800
            and int(binding.get("max_tokens") or 0) <= 400_000
            and int(binding.get("max_physical_requests") or 0) <= 40
            and int(binding.get("max_recoveries") or 0) <= 3
        )
    elif auth == S17_AUTHORIZATION:
        allowed = (
            0 < elapsed <= 1300
            and int(binding.get("max_tokens") or 0) <= 115_000
            and int(binding.get("max_physical_requests") or 0) <= 20
            and int(binding.get("max_recoveries") or 0) <= 3
        )
    elif auth in {S19_AUTHORIZATION, S20_AUTHORIZATION}:
        allowed = (
            0 < elapsed <= 900
            and int(binding.get("max_tokens") or 0) <= 120_000
            and int(binding.get("max_physical_requests") or 0) <= 16
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    elif auth == S21_AUTHORIZATION:
        allowed = (
            0 < elapsed <= 900
            and int(binding.get("max_tokens") or 0) <= 80_000
            and int(binding.get("max_physical_requests") or 0) <= 8
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    elif auth == S22_AUTHORIZATION:
        allowed = (
            0 < elapsed <= 600
            and int(binding.get("max_tokens") or 0) <= 40_000
            and int(binding.get("max_physical_requests") or 0) <= 4
            and int(binding.get("max_recoveries") or 0) <= 1
        )
    elif auth == S41_OBSERVATION:
        allowed = (
            0 < elapsed <= 900
            and int(binding.get("max_tokens") or 0) <= 120_000
            and int(binding.get("max_physical_requests") or 0) <= 16
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    elif auth == CORE_OBSERVATION:
        if any(
            binding.get(key)
            for key in (
                "navigation_query",
                "continuation_checkpoint",
                "accepted_navigation_query",
                "accepted_source_query",
                "accepted_draft_query",
                "reused_page_map_query",
                "verification_history_queries",
                "saved_source_draft",
                "company_task_state",
                "continuation_budget",
            )
        ):
            raise ValueError("core observation refuses saved semantics")
        if str((binding.get("asset") or {}).get("instrument_id") or "") != "600103.SH":
            raise ValueError("core observation is only 600103.SH")
        if (
            binding.get("reading_strategy") != "direct_core_v1"
            or not binding.get("chapter_select")
            or binding.get("task_route_labels") != ["deepseek:deepseek-flash"]
            or not binding.get("task_route_first_only")
        ):
            raise ValueError("core observation sends only the reviewed deepseek chapter entry")
        allowed = (
            0 < elapsed <= 900
            and int(binding.get("max_tokens") or 0) <= 120_000
            and int(binding.get("max_physical_requests") or 0) <= 16
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    elif auth == POST_CLOSURE_OBSERVATION:
        allowed = assert_post_closure_observation(binding, elapsed)
    elif auth == ANCHOR_ALIGNED_OBSERVATION:
        allowed = assert_anchor_aligned_observation(binding, elapsed)
    elif auth == READABLE_SOURCE_OBSERVATION:
        allowed = assert_readable_source_observation(binding, elapsed)
    elif auth == SAMPLE_PREVIEW:
        allowed = assert_sample_preview(binding, elapsed)
    elif auth == S38_OBSERVATION:
        allowed = (
            0 < elapsed <= 900
            and int(binding.get("max_tokens") or 0) <= 120_000
            and int(binding.get("max_physical_requests") or 0) <= 16
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    elif auth == S35_OBSERVATION:
        allowed = (
            0 < elapsed <= 900
            and int(binding.get("max_tokens") or 0) <= 120_000
            and int(binding.get("max_physical_requests") or 0) <= 16
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    elif auth == S32_REGRESSION:
        allowed = (
            0 < elapsed <= 900
            and int(binding.get("max_tokens") or 0) <= 120_000
            and int(binding.get("max_physical_requests") or 0) <= 16
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    elif auth == S23_AUTHORIZATION:
        allowed = (
            0 < elapsed <= 900
            and int(binding.get("max_tokens") or 0) <= 120_000
            and int(binding.get("max_physical_requests") or 0) <= 16
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    elif auth == S27_OFFLINE_DIAGNOSTIC:
        if real:
            raise ValueError("offline diagnostic cannot place a real call")
        allowed = (
            not real
            and binding.get("offline_protocol")
            and 0 < elapsed <= 900
            and int(binding.get("max_tokens") or 0) <= 480_000
            and int(binding.get("max_physical_requests") or 0) <= 32
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    elif auth == S31_COVERAGE:
        allowed = (
            0 < elapsed <= 600
            and int(binding.get("max_tokens") or 0) <= 40_000
            and int(binding.get("max_physical_requests") or 0) <= 4
            and int(binding.get("max_recoveries") or 0) <= 1
        )
    elif auth == S30_OBSERVATION:
        allowed = (
            0 < elapsed <= 1200
            and int(binding.get("max_tokens") or 0) <= 240_000
            and int(binding.get("max_physical_requests") or 0) <= 16
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    elif auth == S28_OBSERVATION:
        allowed = (
            0 < elapsed <= 1200
            and int(binding.get("max_tokens") or 0) <= 240_000
            and int(binding.get("max_physical_requests") or 0) <= 16
            and int(binding.get("max_recoveries") or 0) <= 2
        )
    else:
        allowed = 0 < elapsed <= 900
    if not allowed:
        raise ValueError("entry deadline exceeds the card")
    if real:
        if (
            authorization.get("status") != "authorized"
            or authorization.get("binding_sha256") != binding_hash
            or authorization.get("document_version") != asset["content_hash"]
            or authorization.get("attempt")
            not in {
                "first",
                "successor",
                "special",
                "partial",
                "segment",
                "layered",
                "resume1",
                "resume2",
                "decision",
                "window10",
                "direct1",
                "e1",
                "e2",
                "f1",
                "g2w1",
                "g2w2",
                "repair17",
                "company18",
                "company19",
                "company20",
                "company21",
                "company22",
                "company23",
                "company24",
                "company25",
                "company26",
                "company27",
                "company28",
                "company29",
                "company30",
                "company31",
                "company32",
                "saic1",
                "saic2",
                "saic-closeout",
                "spdb1",
                "spdb-successor",
                "tongfang1",
                "tongfang-successor",
                "saic-core",
                "tongfang-core",
                "spdb-core",
                "tongfang-gap",
                "saic-gap",
                "spdb-gap",
                "saic-role",
                "tongfang-role",
                "spdb-final",
                "spdb-draft",
                "s1-600094",
                "s1-600103",
                "s1-600100",
                "s1-600107",
                "s1-600098",
                "s1-600104",
                "s1-600088",
                "s1-600099",
                "s1-600082",
                "s1-600097",
                "s1-600054",
                "s1-600000",
                "s1-600094-r1",
                "s1-600103-r1",
                "s1-600100-r1",
                "s1-600107-r1",
                "s1-600098-r1",
                "s1-600104-r1",
                "s1-600088-r1",
                "s1-600099-r1",
                "s1-600082-r1",
                "s1-600097-r1",
                "s1-600054-r1",
                "s1-600000-r1",
                "s1-600103-d2",
                "s1-600000-d2",
                "s1-600103-d4",
                "s1-600000-d4",
                "s1-600103-d5",
                "s1-600000-d5",
                "s1-600103-d6",
                "s1-600103-d6b",
                "s1-600000-d6",
                "s1-600103-d7",
                "s1-600000-d7",
                "s1-600103-d8",
                "s1-600103-d8b",
                "s1-600103-d8r",
                "s1-600000-d8",
                "s1-600000-d8b",
                "s1-600000-d8r",
                "s1-600000-d9",
                "s1-600000-d9b",
                "s1-600103-c1",
                "s1-600103-c1b",
                "s1-600000-c1",
                "s1-600000-c1b",
                "s1-600103-s16",
                "s1-600000-s16",
                "s1-600103-s17",
                "s1-600000-s17",
                "s1-600103-s17w2",
                "s1-600000-s17w2",
                "s1-600103-s19",
                "s1-600103-s20",
                "s1-600103-s21",
                "s1-600103-s22",
                "s1-600103-s23",
                "s1-600103-s28",
                "s1-600103-s30",
                "s1-600103-s31",
                "s1-600103-s32",
                "s1-600103-s35",
                "s1-600103-s38",
                "s1-600103-s41",
                "s1-600103-core-observation-20261108",
                "s1-600103-post-closure-20261110",
                "s1-600103-anchor-aligned-20261110",
                "s1-600103-readable-source-20261111",
                "s1-600103-sample-preview-20261111",
                "s1-600000-sample-preview-20261111",
                "s1-600104-sample-preview-20261111",
                "s1-600000-s32",
                "s1-600094-s32",
                "s1-600100-s32",
                "s1-600107-s32",
                "s1-600098-s32",
                "s1-600104-s32",
                "s1-600088-s32",
                "s1-600099-s32",
                "s1-600082-s32",
                "s1-600097-s32",
                "s1-600054-s32",
                "s1-600000-s23",
            }
            or not authorization.get("approval_reference")
        ):
            raise ValueError(
                "A real execution authorization for this binding is required"
            )
        development = binding.get("billing_mode") == "development_unpriced"
        if development:
            if (
                authorization.get("billing_mode") != "development_unpriced"
                or authorization.get("cost_limit_evaluated") is not False
            ):
                raise ValueError(
                    "development observation must record unknown cost explicitly"
                )
        else:
            prices = (
                [source.get("price") for source in binding.get("sources", [])]
                if binding.get("pool")
                else [binding.get("price")]
            )
            if (
                not prices
                or not all(prices)
                or not binding.get("resource_feasibility_passed")
            ):
                raise ValueError(
                    "verified price/context and resource feasibility are required"
                )


def _meter_profile(config, binding: dict) -> dict:
    """The profile this task will send, copied into admission."""
    logical = binding["profile"]
    selected = None
    labels = binding.get("task_route_labels") or []
    if binding.get("pool") and labels:
        pool = config.pool_for_profile(logical)
        label = str(labels[0])
        for member in pool.members:
            if member.source_label == label:
                selected = config.profiles[member.profiles[logical]]
                break
    if selected is None:
        selected = config.concrete_profiles_for(logical)[0]
    return {
        "name": selected.name,
        "model": selected.model,
        "min_output_tokens": selected.min_output_tokens,
        "reasoning_effort": selected.reasoning_effort,
        # Resolve this selected member's output policy against each request's
        # actual response_schema in reading_budget, including auto mode.
        "structured_output_mode": selected.structured_output_mode,
        "supported_structured_output_modes": list(selected.supported_structured_output_modes),
        "allow_prompt_only": selected.allow_prompt_only,
        "max_output_tokens_field": selected.max_output_tokens_field,
        "stream": bool(selected.stream),
        "stream_include_usage": bool(selected.stream_include_usage),
        "disable_thinking": bool(getattr(selected, "disable_thinking", False)),
    }


def _documented_deepseek_output_field(config, selected_names: set[str]):
    """Adapt only the official DeepSeek profile this task sends.

    That profile uses documented max_tokens and explicitly disables thinking.
    A third-party route is unchanged when its model name merely contains
    deepseek. The shared config file is left unchanged.
    """
    from dataclasses import replace

    profiles = {}
    changed = False
    for name, profile in config.profiles.items():
        resource = config.resource_for_profile(profile).name
        if name in selected_names and resource == "deepseek":
            profiles[name] = replace(
                profile,
                max_output_tokens_field="max_tokens",
                disable_thinking=True,
            )
            changed = True
        else:
            profiles[name] = profile
    if not changed:
        return config
    return replace(config, profiles=profiles)


def prepare_gateway(binding: dict, raw_config: dict, *, real: bool):
    """Bind the existing direct profile or pool without replacing gateway routing."""
    from dataclasses import replace
    from decimal import Decimal

    from utils.llm import LlmConfig
    from utils.llm.budget import LlmPrice

    config = LlmConfig.from_mapping(raw_config)
    name = binding["profile"]
    retry_override = binding.get("same_source_max_retries")
    if retry_override is not None:
        limit = int(retry_override)
        if limit < 0:
            raise ValueError("same-source retry override cannot be negative")
        config = replace(
            config,
            profiles={
                profile_name: replace(profile, max_retries=limit)
                for profile_name, profile in config.profiles.items()
            },
        )
    profiles = config.concrete_profiles_for(name)
    if binding.get("pool"):
        route = config.route_for_profile(name)
        pool = config.pool_for_profile(name)
        if (
            route is None
            or route.pool != binding["pool"]
            or config.route_fingerprint(name) != binding["route_fingerprint"]
            or pool.failover.enabled != binding["fallback_allowed"]
        ):
            raise ValueError("pool route/failover binding mismatch")
        sources = binding["sources"]
        labels = binding.get("task_route_labels")
        if labels:
            by_label = {member.source_label: member for member in pool.members}
            if binding.get("task_route_first_only"):
                labels = list(labels)[:1]
            chosen = []
            preferred_first = bool(binding.get("task_route_preferred_first"))
            for index, label in enumerate(labels):
                member = by_label.get(str(label))
                if member is None:
                    raise ValueError(f"task route is not in the current pool: {label}")
                # Process-local only. first_only binds the preferred source
                # alone. preferred_first keeps a spare but does not let it
                # win the opening pick the way a 5:1 weight did on C1.
                if preferred_first:
                    weight = 10_000 if index == 0 else 1
                else:
                    weight = 1 if index == len(labels) - 1 else 5
                chosen.append(replace(member, weight=weight, fallback_only=False))
            pools = dict(config.pools)
            pools[pool.name] = replace(pool, members=tuple(chosen))
            config = replace(config, pools=pools)
    else:
        if name not in config.profiles or binding["fallback_allowed"]:
            raise ValueError(
                "direct binding requires a concrete profile without fallback"
            )
        profiles = (config.profiles[name],)
        config = replace(config, profiles={name: profiles[0]}, routes={}, pools={})
        sources = [binding]

    expected = [
        (p.name, config.resource_for_profile(p).name, p.model) for p in profiles
    ]
    actual = [(s["profile"], s["provider_resource"], s["model"]) for s in sources]
    if not expected or actual != expected:
        raise ValueError("profile/model/resource binding mismatch")
    prices = {}
    development = binding.get("billing_mode") == "development_unpriced"
    synthetic = {
        "input_cny_per_million": "1",
        "output_cny_per_million": "2",
        "basis": "OFFLINE SYNTHETIC PRICE; not evidence of actual billing",
        "context_tokens": 120_000,
    }
    for source in sources:
        if not real:
            price = synthetic
        else:
            price = source.get("price")
            if not price and not development:
                raise ValueError(
                    "verified price/context required for every physical source"
                )
        if not price:
            continue
        prices[(source["provider_resource"], source["model"])] = LlmPrice(
            Decimal(price["input_cny_per_million"]),
            Decimal(price["output_cny_per_million"]),
            price["basis"],
            price["context_tokens"],
        )
    selected_names = {str(source["profile"]) for source in sources}
    return _documented_deepseek_output_field(config, selected_names), prices


def _worker(
    binding: dict, *, run_root: Path, deadline: float, real: bool, authorization: dict
) -> dict:
    nav_groups = run_root / "direct-nav-groups.json"
    if nav_groups.is_file():
        from research.company_profile import direct_reading

        direct_reading.PREPARED_NAV = json.loads(nav_groups.read_text())
    # Heavy imports and initialization run inside the parent's original deadline.
    import asyncio
    from decimal import Decimal
    from types import SimpleNamespace

    from research.announcements import AnnouncementAttachment, AnnouncementRecord
    from research.business_profile_pdf_artifacts import (
        BusinessProfilePdfArtifactStore,
        BusinessProfilePdfPageCache,
    )
    from research.business_profile_production_operations import (
        BusinessProfileAnnouncementFrontierRepository,
    )
    from research.company_profile.operations import (
        CompanyProfileTaskService,
        OfficialAnnualReportPageSource,
    )
    from research.company_profile.report_interpretation import (
        compact_processing_identity,
        offline_processing_identity,
    )
    from research.company_profile.stage5_provider import CommonGatewaySemanticProvider
    from research.storage import ResearchStorageManager
    from utils.config_manager import ResearchConfig, ResearchStorageConfig
    from utils.llm import (
        CallableTransport,
        LlmClient,
        LlmPoolCoordinatorRegistry,
        load_project_environment,
    )
    from utils.llm.budget import LlmRunBudget, LogicalRecoveryPolicy
    from utils.llm.orchestration import ProviderCoordinatorRegistry
    from utils.llm.rate_limit import ProfileLimiterRegistry

    asset = binding["asset"]
    raw_config = json.loads(Path(binding["config_path"]).read_text())["llm"]
    profile_name = binding["profile"]
    gateway_config, prices = prepare_gateway(binding, raw_config, real=real)
    config = ResearchConfig(
        storage=ResearchStorageConfig(
            db_path=str(run_root / "research.db"),
            financials_db_path=str(run_root / "research.db"),
            valuation_db_path=str(run_root / "research.db"),
            interests_db_path=str(run_root / "research.db"),
            quotes_db_path=str(run_root / "quotes.db"),
            attach_quotes_db=False,
        )
    )
    company_path = (
        Path(binding["company_task_state"]) if binding.get("company_task_state") else None
    )
    company_state = None
    if binding.get("run_authorization") == G2_AUTHORIZATION:
        company_state = load_company_task(company_path)
        tokens, requests = company_window_limits(binding, company_state)
        binding["max_tokens"] = tokens
        binding["max_physical_requests"] = requests
    prior_attempts = ()
    if company_state and company_state.get("attempts"):
        prior_attempts = tuple(company_state["attempts"])
    continuation_budget = binding.get("continuation_budget")
    if continuation_budget:
        prior_payload = json.loads(Path(continuation_budget).read_text())
        prior_attempts = tuple(prior_payload.get("attempts") or ())
    budget = LlmRunBudget(
        deadline=deadline,
        prices=prices,
        max_tokens=binding["max_tokens"],
        max_requests=binding["max_physical_requests"],
        max_cost_cny=Decimal(binding["max_cost_cny"]),
        ledger_path=run_root / "physical-budget.json",
        billing_mode=binding.get("billing_mode", "strict"),
        recovery_policy=(
            LogicalRecoveryPolicy(
                max_recoveries=(
                    min(12, int(binding.get("max_recoveries", 12)))
                    if binding.get("run_authorization")
                    == "company_profile_s1_regression.2026-10-26"
                    else min(40, int(binding.get("max_recoveries", 4)))
                    if binding.get("run_authorization")
                    == "company_profile_b2_core_closeout.2026-10-25"
                    else min(
                        16,
                        logical_recovery_count(prior_attempts)
                        + int(binding.get("max_recoveries", 4)),
                    )
                    if binding.get("run_authorization")
                    in {
                        "company_profile_fulltext_core.2026-10-22",
                        "company_profile_b2_cross_industry.2026-10-23",
                    }
                    else 4
                    if binding.get("run_authorization")
                    == "company_profile_company_evidence.2026-10-22"
                    else 6
                    if binding.get("run_authorization")
                    == "company_profile_company_core.2026-10-21"
                    else 4
                    if binding.get("run_authorization")
                    == "company_profile_repair.2026-10-21"
                    else min(3, int(binding.get("max_recoveries", 3)))
                    if binding.get("run_authorization")
                    in {S16_AUTHORIZATION, S17_AUTHORIZATION}
                    else min(2, int(binding.get("max_recoveries", 2)))
                    if binding.get("reading_strategy") == "direct_core_v1"
                    else int(binding.get("max_recoveries", 4))
                ),
                max_per_logical_request=1,
            )
            if binding.get("reading_strategy") in {"layered_v3", "direct_core_v1"}
            else None
        ),
        prior_logical_attempts=prior_attempts,
        run_authorization=binding.get("run_authorization"),
    )
    transport_requests = []
    map_replies = {"count": 0}
    chain_state = {"syntheses": 0, "gaps": 0, "delayed": False}
    stages = {
        "worker_start": time.monotonic(),
        "deadline": deadline,
        "absolute_deadline_seconds": binding["max_elapsed_seconds"],
        "logical_timeout_seconds": int(
            binding.get("logical_request_timeout_seconds") or 120
        ),
    }

    async def empty_inventory(_url, _headers, payload, _timeout):
        request = json.loads(
            next(m["content"] for m in payload["messages"] if m["role"] == "user")
        )
        transport_requests.append(
            {
                "purpose": request["purpose"],
                "source_scope": request.get("source_scope", "full_context"),
                "phase": "replaced_transport",
                "sent_at": time.monotonic(),
                "pages": [p["page"] for p in request["source_pages"]],
                "payload_utf8_bytes": len(
                    json.dumps(
                        payload, ensure_ascii=False, separators=(",", ":")
                    ).encode()
                ),
                "max_output_tokens": payload.get(
                    "max_tokens", payload.get("max_completion_tokens")
                ),
            }
        )
        result = {"request_id": request["request_id"], "purpose": request["purpose"]}
        protocol = binding.get("offline_protocol")
        if protocol == "coverage_repair_v1":
            if request["purpose"] != "verify_views":
                raise ValueError("coverage repair does not reread or redraft")
            claims = request.get("claims") or []

            def compact(value: object) -> str:
                return "".join(str(value or "").split())

            checks = []
            for claim in claims:
                checks.append(
                    {
                        "target_type": "claim",
                        "target_id": claim["claim_id"],
                        "status": "pass",
                        "explanation": "离线只保留已有主张，不重新成稿。",
                    }
                )
            catalog = request.get("evidence_catalog") or {}
            for condition in request.get("source_conditions") or []:
                pieces = [compact(condition.get("description"))]
                raws = list(condition.get("evidence") or [])
                raws.extend(condition.get("evidence_refs") or [])
                for raw in raws:
                    if isinstance(raw, str):
                        raw = catalog.get(raw) or {}
                    if not isinstance(raw, dict):
                        continue
                    anchor = raw.get("anchor") or {}
                    pieces.append(
                        compact(
                            raw.get("quote")
                            or anchor.get("bounded_quote")
                            or anchor.get("model_quote")
                        )
                    )
                needles = [piece for piece in pieces[1:] if len(piece) >= 8] or [
                    piece for piece in pieces if len(piece) >= 8
                ]
                needle = max(needles, key=len) if needles else ""
                matches = []
                for claim in claims:
                    answer = compact(claim.get("answer"))
                    quotes = []
                    for raw in list(claim.get("evidence") or []) + list(
                        claim.get("evidence_refs") or []
                    ):
                        if isinstance(raw, str):
                            raw = catalog.get(raw) or {}
                        if isinstance(raw, dict):
                            anchor = raw.get("anchor") or {}
                            quotes.append(
                                compact(
                                    raw.get("quote")
                                    or anchor.get("bounded_quote")
                                    or ""
                                )
                            )
                    blob = answer + "".join(quotes)
                    if needle and needle in blob:
                        matches.append(claim["claim_id"])
                matches = list(dict.fromkeys(matches))
                if len(matches) == 1:
                    checks.append(
                        {
                            "target_type": "condition",
                            "target_id": condition["condition_id"],
                            "status": "pass",
                            "covers_target_type": "claim",
                            "covers_target_id": matches[0],
                            "explanation": "离线覆盖指向当前已交付主张。",
                        }
                    )
                else:
                    checks.append(
                        {
                            "target_type": "condition",
                            "target_id": condition["condition_id"],
                            "status": "unclear",
                            "explanation": "没有唯一的已交付主张。",
                        }
                    )
            result = {
                "schema_version": "company_profile_report_response.v3",
                "request_id": request["request_id"],
                "purpose": request["purpose"],
                "checks": checks,
            }
            transport_requests[-1]["replay_kind"] = "controlled_sample"
        elif protocol == "nonempty_v3":
            from .resource_probe import protocol_reply

            result = protocol_reply(request)
        elif protocol == "entry_proof_v3":
            from .resource_probe import entry_proof_reply

            result = entry_proof_reply(request)
            if request.get("source_scope") == "page_map":
                map_replies["count"] += 1
                # The first preview may select one page. Later previews do not
                # keep requesting new body pages, or the proof never reaches
                # synthesis.
                if map_replies["count"] > 1:
                    result["requested_pages"] = []
        elif protocol == "batch_commit_v3":
            from .resource_probe import batch_commit_reply

            result = batch_commit_reply(request)
            if request.get("source_scope") == "page_map":
                map_replies["count"] += 1
                if map_replies["count"] > 1:
                    result["requested_pages"] = []
            result.pop("_fail_second_batch", None)
            if request["purpose"] == "synthesize_views":
                from research.company_profile.reads import CompanyProfileReadService

                queried = CompanyProfileReadService(run_root / "output").query(
                    (binding["asset"]["instrument_id"],)
                )
                claims = [
                    claim
                    for profile in queried.get("profiles") or []
                    for view in (profile.get("three_views") or {})
                    .get("views", {})
                    .values()
                    for claim in view.get("claims") or []
                ]
                if any(claim.get("review_state") == "verified" for claim in claims):
                    raise ValueError("controlled_second_batch_failure")
        elif protocol == "gap_loop_v1":
            from .resource_probe import gap_loop_reply

            result = gap_loop_reply(request)
        elif protocol == "core_package_v1":
            from .resource_probe import core_package_reply

            result = core_package_reply(request)
        elif protocol == "s23_follow_v1":
            from .report_wire import project_stored_inventory
            from .resource_probe import core_package_reply

            replay = binding.get("offline_replay_query")
            sent = [int(page["page"]) for page in request.get("source_pages") or []]
            projected = None
            if replay and request["purpose"] == "source_inventory":
                saved = json.loads(Path(replay).read_text())
                for profile in saved.get("profiles") or []:
                    for item in (profile.get("three_views") or {}).get(
                        "call_receipts"
                    ) or []:
                        if (
                            item.get("purpose") == "source_inventory"
                            and [int(page) for page in item.get("source_pages") or []]
                            == sent
                        ):
                            projected = project_stored_inventory(
                                item.get("response_payload") or {}, request
                            )
                            if projected is not None:
                                budget_path = Path(replay).with_name("budget-final.json")
                                attempts = (
                                    json.loads(budget_path.read_text()).get("attempts")
                                    or []
                                    if budget_path.is_file()
                                    else []
                                )
                                physical = [
                                    saved_item
                                    for saved_profile in saved.get("profiles") or []
                                    for saved_item in (
                                        saved_profile.get("three_views") or {}
                                    ).get("call_receipts")
                                    or []
                                    if saved_item.get("physical_request")
                                ]
                                for index, saved_item in enumerate(physical):
                                    if (
                                        [int(page) for page in saved_item.get("source_pages") or []]
                                        == sent
                                        and index < len(attempts)
                                    ):
                                        chain_state["replay_usage"] = int(
                                            attempts[index].get("charged_tokens") or 0
                                        )
                                        break
                            break
                    if projected is not None:
                        break
            if projected is not None:
                result = projected
                transport_requests[-1]["replay_kind"] = "protocol_reconstruction"
            elif binding.get("offline_company_spans"):
                from .resource_probe import company_span_reply

                result = company_span_reply(request)
                transport_requests[-1]["replay_kind"] = "controlled_sample"
            elif request["purpose"] == "source_inventory":
                if binding.get("offline_unmatched_inventory") == "sent_text":
                    result = core_package_reply(request)
                    result["requested_pages"] = []
                else:
                    result = {
                        "schema_version": "company_profile_report_response.v3",
                        "request_id": request["request_id"],
                        "purpose": request["purpose"],
                        "requested_pages": [],
                    }
                    if request.get("source_scope") != "page_map":
                        result["source_conditions"] = []
                if (
                    request.get("source_scope") != "page_map"
                    and binding.get("offline_role_sample") == "present"
                ):
                    evidence = []
                    for page in request.get("source_pages") or []:
                        text = str(page.get("text") or "")
                        for needle in (
                            "国内木竹片采购",
                            "自主生产的经营模式",
                            "产品直销，以销定产",
                        ):
                            if needle not in text:
                                continue
                            evidence.append(
                                {"page": int(page["page"]), "quote": needle}
                            )
                    if evidence:
                        result.setdefault("source_conditions", [])
                        result["source_conditions"].append(
                            {
                                "condition_id": "company-operating-mode",
                                "dimension": "supply_chain_role",
                                "description": "所供原文写出的采购、生产和销售方式。",
                                "evidence": evidence,
                                "major": True,
                                "statement_status": "current",
                            }
                        )
                transport_requests[-1]["replay_kind"] = "controlled_sample"
            else:
                result = core_package_reply(request)
                if binding.get("offline_role_sample") == "withheld":
                    if request["purpose"] == "synthesize_views":
                        result["claims"] = [
                            claim
                            for claim in result.get("claims") or []
                            if not any(
                                "operating-role" in str(item)
                                for item in claim.get("condition_ids") or []
                            )
                        ]
                    if request["purpose"] == "verify_views":
                        result["checks"] = [
                            check
                            for check in result.get("checks") or []
                            if "operating-role" not in str(check.get("target_id") or "")
                            and "operating-role"
                            not in str(check.get("covers_target_id") or "")
                        ]
                transport_requests[-1]["replay_kind"] = "controlled_sample"
        elif protocol == "fixed_core_v1":
            result = _fixed_core_reply(request, binding)
            transport_requests[-1]["replay_kind"] = "controlled_sample"
        elif protocol == "closeout_v1":
            from .resource_probe import core_package_reply

            result = core_package_reply(request)
        elif protocol == "group_recover_v1":
            from .resource_probe import core_package_reply

            if request["purpose"] == "synthesize_views":
                chain_state["syntheses"] += 1
                dimensions = {
                    str(item.get("dimension") or "")
                    for item in request.get("source_conditions") or []
                }
                if chain_state["syntheses"] == 1 or dimensions == {"input_exposure"}:
                    raise TimeoutError("controlled_synthesis_timeout")
            result = core_package_reply(request)
        elif protocol in {"direct_chain_v1", "direct_chain_fail_v1"}:
            from .resource_probe import direct_chain_reply

            if (
                protocol == "direct_chain_fail_v1"
                and request["purpose"] == "synthesize_views"
                and chain_state["syntheses"] >= 1
            ):
                raise ValueError("controlled_later_package")
            if request["purpose"] == "synthesize_views":
                chain_state["syntheses"] += 1
            result = direct_chain_reply(request)
            if (
                protocol == "direct_chain_fail_v1"
                and request["purpose"] == "verify_views"
                and chain_state.get("verifies", 0) == 0
            ):
                for check in result.get("checks") or []:
                    if check.get("target_id") == "chain-claim-4":
                        check["status"] = "block"
                chain_state["verifies"] = 1
            if (
                protocol == "direct_chain_fail_v1"
                and request["purpose"] == "source_inventory"
                and request.get("source_scope") != "page_map"
                and chain_state["gaps"] >= 1
            ):
                raise ValueError("controlled_later_package")
            if (
                request["purpose"] == "source_inventory"
                and request.get("source_scope") != "page_map"
                and chain_state["gaps"] == 0
            ):
                page = int(request["source_pages"][0]["page"])
                result["requested_pages"] = [page + 1]
                chain_state["gaps"] += 1
            if (
                request["purpose"] == "verify_views"
                and not chain_state["delayed"]
                and not binding.get("chapter_select")
            ):
                await asyncio.sleep(8)
                chain_state["delayed"] = True
        encoded = json.dumps(result, ensure_ascii=False)
        transport_requests[-1]["response_utf8_bytes"] = len(encoded.encode())
        replay_usage = (
            chain_state.pop("replay_usage")
            if protocol == "s23_follow_v1" and "replay_usage" in chain_state
            else None
        )
        usage = (
            {
                "prompt_tokens": int(replay_usage),
                "completion_tokens": 0,
                "total_tokens": int(replay_usage),
            }
            if replay_usage is not None
            else {"prompt_tokens": 80, "completion_tokens": 40, "total_tokens": 120}
            if protocol
            in {
                "entry_proof_v3",
                "direct_chain_v1",
                "direct_chain_fail_v1",
                "gap_loop_v1",
            }
            else {
                "prompt_tokens": 4000,
                "completion_tokens": 8000,
                "total_tokens": 12000,
            }
            if protocol == "group_recover_v1" and request["purpose"] == "synthesize_views"
            else {
                "prompt_tokens": 2500,
                "completion_tokens": 3500,
                "total_tokens": 6000,
            }
            if protocol == "group_recover_v1" and request["purpose"] == "verify_views"
            else None
        )
        data = {"choices": [{"message": {"content": encoded}}]}
        if usage is not None:
            data["usage"] = usage
        return {"status_code": 200, "data": data}

    if real:
        load_project_environment()
    client = LlmClient(
        gateway_config,
        physical_budget=budget,
        **(
            {}
            if real
            else {
                "transport": CallableTransport(empty_inventory),
                "environment": {
                    p.api_key_env: "offline-placeholder"
                    for p in gateway_config.concrete_profiles_for(profile_name)
                },
                "limiter_registry": ProfileLimiterRegistry(),
                "provider_coordinator_registry": ProviderCoordinatorRegistry(),
                "pool_coordinator_registry": LlmPoolCoordinatorRegistry(),
            }
        ),
    )
    stages["client_ready"] = time.monotonic()

    class ProbeProvider(CommonGatewaySemanticProvider):
        offline_only = True

    provider = (CommonGatewaySemanticProvider if real else ProbeProvider)(
        client=client,
        profile=profile_name,
        max_output_tokens=4000,
        timeout_seconds=float(binding["max_elapsed_seconds"]),
        execution_authorization=authorization,
    )

    class LocalArtifactStore(BusinessProfilePdfArtifactStore):
        def artifact_path(self, source_pdf_path, **kwargs):
            return super().artifact_path(
                run_root / "pdf-cache" / "source.pdf", **kwargs
            )

        def page_cache(self):
            return BusinessProfilePdfPageCache(run_root / "page-cache")

    bound_repository = SimpleNamespace(
        shared_asset_access=True,
        checkpoint_root=run_root / "checkpoints",
        get_bound_source_asset=lambda _item: asset,
    )
    native_source = OfficialAnnualReportPageSource(
        bound_repository, artifact_store=LocalArtifactStore()
    )
    source_receipt = {}

    def load_pages(item):
        if (item["instrument_id"], item["announcement_id"], item["report_period"]) != (
            asset["instrument_id"],
            asset["filing_id"],
            asset["report_period"],
        ):
            raise ValueError("queue item differs from frozen report")
        budget.remaining()
        source = native_source(item)
        if not source:
            raise ValueError("frozen report could not be parsed")
        pages = source["pages"]
        if len(pages) != binding["physical_pages"]:
            raise ValueError("physical page count differs from binding")
        source_receipt.update(
            {
                "report": source["report"].model_dump(mode="json"),
                "physical_pages": len(pages),
                "readable_pages": sum(p["readable"] for p in pages),
                "characters": sum(len(p["text"]) for p in pages),
                "utf8_bytes": sum(len(p["text"].encode()) for p in pages),
                "page_text_sha256": {
                    str(p["page"]): hashlib.sha256(p["text"].encode()).hexdigest()
                    for p in pages
                },
                "layout_pages": [p["page"] for p in pages if p.get("layout_text")],
            }
        )
        if binding.get("partial_slice"):
            expected = json.loads(
                Path(binding["navigation_source_receipt"]).read_text()
            )["page_text_sha256"]
            if expected != source_receipt["page_text_sha256"]:
                raise ValueError("navigation_page_hash_mismatch")
        write_json(run_root / "source-receipt.json", source_receipt)
        stages["pages_loaded"] = time.monotonic()
        budget.remaining()
        return source

    storage = ResearchStorageManager(config)
    identity = offline_processing_identity()
    if binding.get("discovery_scope"):
        identity = compact_processing_identity(
            discovery_scope=binding["discovery_scope"]
        )
    if real:
        identity.update(
            execution_mode="provider",
            model=(
                f"pool:{binding['pool']}:{binding['route_fingerprint']}"
                if binding.get("pool")
                else binding["model"]
            ),
        )
    if binding.get("reading_strategy") in {"layered_v3", "direct_core_v1"}:
        from research.company_profile.report_interpretation import (
            direct_core_processing_identity,
            layered_processing_identity,
        )

        identity = (
            direct_core_processing_identity()
            if binding.get("reading_strategy") == "direct_core_v1"
            else layered_processing_identity()
        )
        if real:
            identity.update(
                execution_mode="provider",
                model=(
                    f"pool:{binding['pool']}:{binding['route_fingerprint']}"
                    if binding.get("pool")
                    else binding["model"]
                ),
            )
        identity["max_physical_requests"] = binding["max_physical_requests"]
        identity["ledger_tokens"] = binding["max_tokens"]
        identity["request_reservation_limit"] = int(
            binding.get("request_reservation_limit", 24_000)
        )
        if binding.get("prior_charged_tokens"):
            identity["prior_charged_tokens"] = int(binding["prior_charged_tokens"])
        for key in (
            "nav_output_tokens",
            "source_output_tokens",
            "body_output_tokens",
            "verify_output_tokens",
        ):
            if binding.get(key):
                identity[key] = int(binding[key])
        if binding.get("logical_request_timeout_seconds"):
            identity["logical_request_timeout_seconds"] = int(
                binding["logical_request_timeout_seconds"]
            )
        if binding.get("max_physical_attempt_seconds"):
            identity["max_physical_attempt_seconds"] = int(
                binding["max_physical_attempt_seconds"]
            )
        if binding.get("max_payload_utf8_bytes"):
            identity["max_payload_utf8_bytes"] = int(binding["max_payload_utf8_bytes"])
        if authorization:
            identity["logical_entry_id"] = str(authorization.get("attempt") or "")
        identity["protect_tail"] = not bool(
            binding.get("defer_tail_to_next_window")
        )
        if binding.get("accepted_navigation_query"):
            identity["accepted_page_map_receipts"] = load_twelfth_navigation(binding)
        if binding.get("reused_page_map_query"):
            prior = json.loads(Path(binding["reused_page_map_query"]).read_text())
            maps = []
            for profile in prior.get("profiles") or []:
                for item in (profile.get("three_views") or {}).get("call_receipts") or []:
                    if item.get("source_scope") == "page_map" and item.get("status") == "success":
                        maps.append(item)
            if len(maps) == 1 and len(maps[0].get("source_pages") or []) == 208:
                identity["accepted_page_map_receipts"] = maps
        if binding.get("accepted_source_query"):
            identity["accepted_source_receipts"] = load_saved_source_discovery(binding)
        if binding.get("accepted_draft_query"):
            identity["accepted_prior_draft"] = load_saved_draft(binding)
        if binding.get("core_gap_closeout"):
            identity["core_gap_closeout"] = True
        if binding.get("successor_core_closeout"):
            identity["successor_core_closeout"] = True
        if binding.get("read_remaining_sources"):
            identity["read_remaining_sources"] = True
        if binding.get("chapter_select"):
            identity["chapter_select"] = True
            identity["prompt_version"] = (
                "company_profile_report_reading.2026-11-03.chapter-core.v1"
            )
            identity["product_contract"] = (
                "company_profile_product_contract.2026-10-27.llm-led.v8"
            )
            identity["meter_profile"] = _meter_profile(gateway_config, binding)
        if binding.get("source_reference") == "anchor_v1":
            identity["source_reference"] = "anchor_v1"
        if binding.get("sample_preview") == "company_v1":
            identity["sample_preview"] = "company_v1"
        if binding.get("compatible_continue"):
            identity["compatible_continue"] = True
        if binding.get("saved_source_draft"):
            identity["saved_source_draft"] = True
            identity["compatible_continue"] = True
        if binding.get("core_repair_pages"):
            identity["core_repair_pages"] = [
                int(page) for page in binding["core_repair_pages"]
            ]
        if binding.get("continue_unread"):
            identity["continue_unread"] = True
        if binding.get("retract_claim_ids"):
            identity["retract_claim_ids"] = list(binding["retract_claim_ids"])
        if binding.get("defer_claim_ids"):
            identity["defer_claim_ids"] = list(binding["defer_claim_ids"])
        if binding.get("verification_history_queries"):
            identity["verification_history_queries"] = list(
                binding["verification_history_queries"]
            )
        if binding.get("supplement_context_terms"):
            identity["supplement_context_terms"] = list(binding["supplement_context_terms"])
        if binding.get("project_claim_ids"):
            identity["project_claim_ids"] = list(binding["project_claim_ids"])
        if binding.get("accepted_candidate_query"):
            identity["accepted_candidate_receipts"] = load_thirteenth_candidates(binding)
        if binding.get("isolated_claim_ids"):
            identity["isolated_claim_ids"] = list(binding["isolated_claim_ids"])
        refuse_layered_semantic_continuation(binding)
    if binding.get("partial_slice"):
        identity.update(
            partial_slice=True,
            ledger_tokens=binding["max_tokens"],
            max_physical_requests=binding["max_physical_requests"],
            navigation_query=binding["navigation_query"],
            parent_attempt=binding.get("parent_attempt", "special"),
        )
        if binding.get("diagnostic_span"):
            identity["diagnostic_span"] = binding["diagnostic_span"]
    service = CompanyProfileTaskService(
        storage=storage,
        output_root=run_root / "output",
        checkpoint_root=run_root / "checkpoints",
        page_source=load_pages,
        provider=provider,
        processing_identity=identity,
        execution_budget=budget,
        token_budget=int(binding["max_tokens"]),
        shared_asset_access=SimpleNamespace(),
    )
    announcement = binding["announcement"]
    BusinessProfileAnnouncementFrontierRepository(storage).upsert_record(
        instrument={
            "instrument_id": asset["instrument_id"],
            "symbol": asset["instrument_id"].split(".")[0],
            "exchange": announcement["exchange"],
        },
        record=AnnouncementRecord(
            source=asset["source"],
            source_announcement_id=asset["filing_id"],
            announcement_key=f"{asset['source']}:{asset['filing_id']}",
            title=announcement["title"],
            published_at=asset["published_at"],
            symbols=(asset["instrument_id"].split(".")[0],),
            attachments=(
                AnnouncementAttachment(
                    source_url=announcement["source_url"], file_extension="PDF"
                ),
            ),
        ),
    )

    async def execute():
        try:
            stages["execute_start"] = time.monotonic()
            stages["budget_remaining_before_execute"] = budget.remaining_time()
            ran = await service.execute(
                "run",
                knowledge_cutoff=binding["knowledge_cutoff"],
                instrument_ids=(asset["instrument_id"],),
                max_items=1,
                max_elapsed_seconds=budget.remaining(),
            )
            stages["execute_done"] = time.monotonic()
            query = await service.execute(
                "query", instrument_ids=(asset["instrument_id"],)
            )
            export = await service.execute(
                "export",
                instrument_ids=(asset["instrument_id"],),
                output_directory=str(run_root / "export"),
            )
            stages["query_export_done"] = time.monotonic()
            budget.remaining_time()
            write_json(run_root / "query.json", query)
            write_json(run_root / "export.json", export)
            return {
                "run": ran,
                "query_export_equal": query["profiles"] == export["profiles"],
                "delivered": query["delivered"],
            }
        finally:
            await client.close()

    try:
        result = asyncio.run(execute())
    finally:
        snapshot = budget.snapshot()
        write_json(run_root / "budget-final.json", snapshot)
        write_json(
            run_root / "entry-stages.json",
            {
                **stages,
                "transport_sends": len(transport_requests),
                "ledger_physical_requests": snapshot.get("physical_requests"),
                "ledger_charged_tokens": snapshot.get("charged_tokens"),
                "worker_elapsed_seconds": time.monotonic() - stages["worker_start"],
            },
        )
        if company_path is not None and company_state is not None:
            snapshot = budget.snapshot()
            company_state["charged_tokens"] = int(company_state.get("charged_tokens") or 0) + int(
                snapshot.get("charged_tokens") or 0
            )
            company_state["physical_requests"] = int(
                company_state.get("physical_requests") or 0
            ) + int(snapshot.get("physical_requests") or 0)
            company_state["recoveries"] = logical_recovery_count(company_state["attempts"])
            company_state["windows_used"] = int(company_state.get("windows_used") or 0) + 1
            previous_claims = list(company_state.get("carried_claims") or [])
            query_path = run_root / "query.json"
            if query_path.is_file():
                query = json.loads(query_path.read_text())
                profiles = query.get("profiles") or []
                if profiles and (profiles[0].get("three_views") or {}).get("views"):
                    carried = []
                    pages = set()
                    for profile in profiles:
                        views = (profile.get("three_views") or {}).get("views") or {}
                        for view in views.values():
                            for claim in view.get("claims") or []:
                                if claim.get("review_state") == "verified":
                                    carried.append(claim)
                                    for evidence in claim.get("evidence") or []:
                                        if evidence.get("page"):
                                            pages.add(int(evidence["page"]))
                    if carried:
                        company_state["carried_claims"] = carried
                        company_state["completed_pages"] = sorted(pages)
                    else:
                        company_state["carried_claims"] = previous_claims
                else:
                    company_state["carried_claims"] = previous_claims
            write_json(company_path, company_state)
        write_json(
            run_root / "offline-transport.json",
            {"real_calls": 0 if not real else None, "requests": transport_requests},
        )
    return {
        "classification": "real_attempt" if real else "offline_empty_inventory_probe",
        "source": source_receipt,
        **result,
    }


def main() -> int:
    started = time.monotonic()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binding", type=Path, required=True)
    parser.add_argument("--run-root", type=Path, required=True)
    parser.add_argument("--authorization", type=Path)
    parser.add_argument("--real", action="store_true")
    parser.add_argument("--worker-deadline", type=float, help=argparse.SUPPRESS)
    args = parser.parse_args()
    binding = json.loads(args.binding.read_text())
    authorization = (
        json.loads(args.authorization.read_text()) if args.authorization else {}
    )
    run_root = args.run_root.resolve()
    if not run_root.is_relative_to(Path("data/QuoteBak").resolve()):
        raise ValueError("B1 isolated run root must be under QuoteBak")
    validate_binding(
        binding,
        real=args.real,
        authorization=authorization,
        binding_hash=digest(args.binding),
    )
    refuse_layered_semantic_continuation(binding)
    if binding.get("partial_slice"):
        preflight_partial(binding)
    if binding.get("reading_strategy") == "layered_v3":
        preflight_layered(binding)
    if (
        binding.get("reading_strategy") == "direct_core_v1"
        and args.worker_deadline is None
        and not binding.get("accepted_navigation_query")
        and not binding.get("chapter_select")
        and binding.get("run_authorization")
        not in {
            "company_profile_fulltext_core.2026-10-22",
            "company_profile_b2_cross_industry.2026-10-23",
            "company_profile_b2_core_closeout.2026-10-25",
            "company_profile_s1_regression.2026-10-26",
        }
    ):
        direct_plan = preflight_direct_core(binding)
    else:
        direct_plan = None
    if binding.get("accepted_navigation_query") and args.worker_deadline is None:
        load_twelfth_navigation(binding)
    if binding.get("accepted_candidate_query") and args.worker_deadline is None:
        load_thirteenth_candidates(binding)
    if args.worker_deadline is not None:
        finish_worker(
            run_root,
            lambda: _worker(
                binding,
                run_root=run_root,
                deadline=args.worker_deadline,
                real=args.real,
                authorization=authorization,
            ),
        )
        return 0
    deadline = started + binding["max_elapsed_seconds"]
    run_root.mkdir(parents=True, exist_ok=False)
    if direct_plan is not None:
        write_json(run_root / "direct-plan.json", direct_plan)
        write_json(run_root / "direct-nav-groups.json", direct_plan["navigation_pages"])
    if args.real:
        # A freezes one shared attempt directory for first + successor. Never resume
        # or overwrite an attempted identity, including a crash or a timeout.
        attempts = Path(binding["attempt_directory"])
        attempts.mkdir(parents=True, exist_ok=True)
        if (
            authorization["attempt"] == "successor"
            and not (attempts / "first.json").is_file()
        ):
            raise ValueError("successor requires the protected first attempt")
        if authorization["attempt"] == "partial" and not (
            (attempts / "first.json").is_file()
            and (attempts / "successor.json").is_file()
            and (attempts / "special.json").is_file()
        ):
            raise ValueError(
                "partial attempt requires the protected first, successor and special markers"
            )
        if authorization["attempt"] == "resume1" and not (attempts / "layered.json").is_file():
            raise ValueError("resume1 requires the protected layered attempt")
        if authorization["attempt"] == "resume2" and not (
            (attempts / "layered.json").is_file()
            and (attempts / "resume1.json").is_file()
        ):
            raise ValueError("resume2 requires the protected layered and resume1 markers")
        if authorization["attempt"] == "decision" and not (
            (attempts / "layered.json").is_file()
            and (attempts / "resume1.json").is_file()
            and (attempts / "resume2.json").is_file()
        ):
            raise ValueError(
                "decision requires the protected layered, resume1 and resume2 markers"
            )
        if authorization["attempt"] == "window10" and not (
            (attempts / "decision.json").is_file()
        ):
            raise ValueError("window10 requires the protected decision marker")
        if authorization["attempt"] == "direct1" and not (
            (attempts / "window10.json").is_file()
        ):
            raise ValueError("direct1 requires the protected window10 marker")
        if authorization["attempt"] == "e1" and not (attempts / "direct1.json").is_file():
            raise ValueError("e1 requires the protected direct1 marker")
        if authorization["attempt"] == "e2" and not (attempts / "e1.json").is_file():
            raise ValueError("e2 requires the protected e1 marker")
        if authorization["attempt"] == "f1" and not (attempts / "e2.json").is_file():
            raise ValueError("f1 requires the protected e2 marker")
        if authorization["attempt"] == "company22" and not (
            (attempts / "company21.json").is_file()
        ):
            raise ValueError("company22 requires the protected company21 marker")
        if authorization["attempt"] == "company23" and not (
            (attempts / "company22.json").is_file()
        ):
            raise ValueError("company23 requires the protected company22 marker")
        if authorization["attempt"] == "company25" and not (
            (attempts / "company24.json").is_file()
        ):
            raise ValueError("company25 requires the protected company24 marker")
        if authorization["attempt"] == "company26" and not (
            (attempts / "company25.json").is_file()
        ):
            raise ValueError("company26 requires the protected company25 marker")
        if authorization["attempt"] == "company27" and not (
            (attempts / "company26.json").is_file()
        ):
            raise ValueError("company27 requires the protected company26 marker")
        if authorization["attempt"] == "company28" and not (
            (attempts / "company27.json").is_file()
        ):
            raise ValueError("company28 requires the protected company27 marker")
        if authorization["attempt"] == "company29" and not (
            (attempts / "company28.json").is_file()
        ):
            raise ValueError("company29 requires the protected company28 marker")
        if authorization["attempt"] == "company30" and not (
            (attempts / "company29.json").is_file()
        ):
            raise ValueError("company30 requires the protected company29 marker")
        if authorization["attempt"] == "company31" and not (
            (attempts / "company30.json").is_file()
        ):
            raise ValueError("company31 requires the protected company30 marker")
        if authorization["attempt"] == "company32" and not (
            (attempts / "company31.json").is_file()
        ):
            raise ValueError("company32 requires the protected company31 marker")
        if authorization["attempt"] == "saic2" and not (attempts / "saic1.json").is_file():
            raise ValueError("saic2 requires the protected saic1 marker")
        if authorization["attempt"] == "company20" and not (
            (attempts / "company19.json").is_file()
        ):
            raise ValueError("company20 requires the protected company19 marker")
        if authorization["attempt"] == "g2w2" and not (attempts / "g2w1.json").is_file():
            raise ValueError("g2w2 requires the protected g2w1 marker")
        if authorization["attempt"] == "layered" and not (
            (attempts / "first.json").is_file()
            and (attempts / "successor.json").is_file()
            and (attempts / "special.json").is_file()
            and (attempts / "partial.json").is_file()
            and (attempts / "segment.json").is_file()
        ):
            raise ValueError(
                "layered attempt requires the five protected earlier markers"
            )
        if authorization["attempt"] == "segment" and not (
            (attempts / "first.json").is_file()
            and (attempts / "successor.json").is_file()
            and (attempts / "special.json").is_file()
            and (attempts / "partial.json").is_file()
        ):
            raise ValueError(
                "segment attempt requires the protected first, successor, special and partial markers"
            )
        with (attempts / f"{authorization['attempt']}.json").open("x") as marker:
            json.dump(
                {
                    "binding_sha256": digest(args.binding),
                    "authorization": authorization,
                    "run_root": str(run_root),
                },
                marker,
            )
    command = [
        sys.executable,
        "-m",
        __name__,
        "--binding",
        str(args.binding.resolve()),
        "--run-root",
        str(run_root),
        "--worker-deadline",
        str(deadline),
    ]
    # __main__ is not an importable worker module when invoked using -m.
    command[2] = "research.company_profile.bounded_entry"
    if args.real:
        command.append("--real")
        command.extend(["--authorization", str(args.authorization.resolve())])
    try:
        code = supervise(command, deadline=deadline, log_path=run_root / "entry.log")
        write_json(
            run_root / "supervisor.json",
            {"exit_code": code, "elapsed_seconds": time.monotonic() - started},
        )
        return code
    except (TimeoutError, subprocess.TimeoutExpired):
        write_json(
            run_root / "supervisor.json",
            {
                "exit_code": 124,
                "status": "entry_deadline_exhausted_workers_killed",
                "elapsed_seconds": time.monotonic() - started,
            },
        )
        deliver_saved_profile(run_root, binding["asset"]["instrument_id"])
        return 124


if __name__ == "__main__":
    raise SystemExit(main())
