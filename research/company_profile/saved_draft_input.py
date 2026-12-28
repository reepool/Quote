"""Bind captured workpaper bytes to the existing local-only runtime input."""
from __future__ import annotations

from dataclasses import dataclass
import gzip
import hashlib
import json
from pathlib import Path
from typing import Any

from .models import ReportIdentity
from .workpaper import WorkpaperReadingScope
from .workpaper_sections import SectionSelection


def _sha(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _read(reference: Any, root: Path) -> dict:
    data = (root / reference.path).read_bytes()
    if _sha(data) != reference.sha256:
        raise ValueError("saved workpaper input hash differs from its explicit reference")
    value = json.loads(data)
    if not isinstance(value, dict):
        raise ValueError("saved workpaper input must be an object")
    return value


def _wire(receipt: dict, ledger: dict, sequence: int) -> tuple[dict, str, dict]:
    attempts = [a for a in ledger.get("attempts", ()) if a.get("sequence") == sequence]
    if len(attempts) != 1 or receipt.get("status_code") != 200:
        raise ValueError("saved physical response has no matching original attempt")
    attempt = attempts[0]
    response = receipt["response"]
    choices = response.get("choices") or ()
    if len(choices) != 1 or choices[0].get("finish_reason") != "stop":
        raise ValueError("saved physical response was not a complete stop response")
    content = choices[0].get("message", {}).get("content")
    if (not isinstance(content, str) or not content
        or _sha(content.encode()) != (attempt.get("stream_summary") or {}).get("content_sha256")
        or response.get("model") != attempt.get("model")
        or receipt["request"].get("model") != attempt.get("model")
        or not attempt.get("source_label") or not attempt.get("profile")
        or not attempt.get("logical_request_id")):
        raise ValueError("saved model content/author does not match the original ledger")
    usage = response.get("usage") or {}
    prior_usage = attempt.get("usage") or {}
    if usage.get("total_tokens") != prior_usage.get("total_tokens"):
        raise ValueError("saved supplier usage differs from the original ledger")
    payloads = []
    for message in receipt["request"].get("messages", ()):
        if message.get("role") != "user":
            continue
        try:
            payload = json.loads(message.get("content", ""))
        except (TypeError, json.JSONDecodeError):
            continue
        if isinstance(payload, dict) and "report" in payload:
            payloads.append(payload)
    if len(payloads) != 1:
        raise ValueError("saved model request must have one bound report payload")
    return payloads[0], content, attempt


@dataclass(frozen=True)
class SavedDraftInput:
    report: ReportIdentity
    pages: tuple[dict, ...]
    source_pdf_path: str
    identity: dict
    resume: dict

    def source(self, item):
        if (item.get("instrument_id") != self.report.instrument_id
            or item.get("report_period") != self.report.report_period
            or (item.get("metadata") or {}).get("published_at") != self.report.published_at):
            raise ValueError("queued report differs from the saved workpaper source")
        source = {"report": self.report, "pages": self.pages, "source_pdf_path": self.source_pdf_path}
        if self.resume.get("mode") == "selection_only":
            from .execution import processing_identity_from_item

            current = processing_identity_from_item(item)
            if (current.get("workpaper_selection_only") is not True
                or current.get("workpaper_extraction_resume_hash") != self.identity["workpaper_extraction_resume_hash"]):
                return source  # Review/enrichment sources do not replay initial navigation.
        return {**source, "workpaper_extraction_resume": self.resume}


def load_saved_selection_input(plan: Any, root: Path) -> SavedDraftInput:
    """Bind a completed real navigation stage, with no invented failed draft.

    The small source context is the archived original input-identity projection,
    not a reconstructed checkpoint. Old requests/usage remain retained metadata;
    the ordinary task owner creates a separate budget for new extraction/review.
    """
    from types import SimpleNamespace

    from research.document_processing.annual_report_pdf_artifacts import (
        BusinessProfilePdfArtifactStore,
    )
    from .workpaper_llm import NESTED_NUMBERING_PREPROCESSING_VERSION
    from .workpaper_sections import canonicalize_section_selection, index_sections

    saved = plan.saved_selection
    descriptor = _read(saved.source_descriptor, root)
    if (set(descriptor) != {"schema_version", "report", "source_pdf_path", "native_cache", "frozen_plan", "source_context"}
        or descriptor["schema_version"] != "company_profile_saved_selection_source.v1"):
        raise ValueError("explicit selection-only source descriptor required")

    def reference(name):
        value = descriptor[name]
        if not isinstance(value, dict) or set(value) != {"path", "sha256"}:
            raise ValueError("selection-only descriptor requires exact file/hash references")
        return SimpleNamespace(**value)

    report = ReportIdentity.model_validate(descriptor["report"])
    frozen, context = _read(reference("frozen_plan"), root), _read(reference("source_context"), root)
    if (plan.instrument_ids != (report.instrument_id,)
        or plan.document_versions != {report.instrument_id: report.document_version}
        or frozen.get("instrument_ids") != list(plan.instrument_ids)
        or frozen.get("document_versions") != plan.document_versions
        or frozen.get("knowledge_cutoff") != plan.knowledge_cutoff.isoformat()
        or frozen.get("authorization_status") != "authorized"
        or frozen.get("action") not in {"run", "first_read"}
        or ReportIdentity.model_validate(context["report"]) != report
        or not context.get("work_id") or context.get("reading_scope") is not None):
        raise ValueError("saved selection plan/context/report scope differs")
    observed = context["input_identity"]
    if any(observed.get(key) != getattr(report, key) for key in
           ("instrument_id", "report_id", "document_version", "report_period")):
        raise ValueError("saved selection original input identity differs")
    original = dict(observed["processing_identity"])
    if (original.get("execution_mode") != "provider"
        or original.get("reading_strategy") != "chapter_workpaper_v1"
        or original.get("preprocessing_version") != NESTED_NUMBERING_PREPROCESSING_VERSION
        or original.get("section_guide_version") != frozen.get("section_guide_version")
        or original.get("section_guide_version") != plan.section_guide_version
        or original.get("task_route_snapshots") != [frozen["extract"], frozen["review"]]):
        raise ValueError("saved selection original processing policy differs")
    source_path = root / descriptor["source_pdf_path"]
    if _sha(source_path.read_bytes()) != report.document_version:
        raise ValueError("source PDF hash differs from saved selection")
    cache_ref = reference("native_cache")
    cache_path = root / cache_ref.path
    cache_bytes = cache_path.read_bytes()
    if _sha(cache_bytes) != cache_ref.sha256:
        raise ValueError("saved selection native cache hash differs")
    # Reuse the original immutable artifact validation, including internal hash.
    BusinessProfilePdfArtifactStore().read_artifact(cache_path, expected_content_hash=report.document_version)
    cache = json.loads(gzip.decompress(cache_bytes) if cache_bytes.startswith(b"\x1f\x8b") else cache_bytes)
    pages = tuple(cache["pages"])
    wire, ledger = _read(saved.selection_receipt, root), _read(saved.ledger, root)
    request, raw, attempt = _wire(wire, ledger, saved.selection_sequence)
    from .gateway_provider import report_logical_id

    logical_id = report_logical_id(dict(purpose="select_profile_sections", logical_entry_id=context["work_id"],
        logical_targets=[_sha(json.dumps(request, ensure_ascii=False, sort_keys=True).encode())]))
    if (request.get("report") != report.model_dump(mode="json")
        or request.get("section_guide_version") != original["section_guide_version"]
        or attempt.get("status") != "success" or attempt.get("error_code")
        or attempt.get("finish_reason") != "stop"
        or attempt["logical_request_id"] != logical_id
        or any(row.get("logical_request_id") != logical_id for row in ledger.get("attempts", ()))
        or not any(member["name"] == attempt["profile"] and member["model"] == attempt["model"]
                   and member["host"] == wire.get("host") for member in frozen["extract"]["members"])):
        raise ValueError("saved accepted selection/author differs or extraction already attempted")
    for field, supplier_field in (("input_tokens", "prompt_tokens"), ("output_tokens", "completion_tokens")):
        expected = (attempt.get("usage") or {}).get(field)
        usage = wire["response"].get("usage") or {}
        if expected is not None and usage.get(field, usage.get(supplier_field)) != expected:
            raise ValueError("saved selection supplier usage differs")
    index = index_sections(pages, exclude_footer_labels=True, nested_parenthetical_items=True,
                           include_report_definitions=True)
    parents = {section.section_path: section.section_id for section in index}
    supplied = [[s.section_id, parents.get(s.section_path[:-1]), s.section_path[-1], s.characters] for s in index]
    if (request.get("section_columns") != ["section_id", "parent_id", "title", "characters"]
        or request.get("sections") != supplied):
        raise ValueError("saved selection request index differs from bound native source")
    selected = json.loads(raw)
    canonicalize_section_selection(index, SectionSelection.model_validate(selected))
    # The provider receipt uses the final physical request hash, not the
    # routed correlation hash. Recover only under the unchanged frozen config.
    from utils.llm.client import stable_hash
    from utils.llm.models import LlmConfig
    from utils.llm.schema import compact_schema_instruction, normalize_schema
    from .task_entry import logical_route_snapshot

    schema = SectionSelection.model_json_schema()
    messages = wire["request"]["messages"]
    if (len(messages) != 3 or messages[0] != {
            "role": "system", "content": compact_schema_instruction(normalize_schema(schema))}
        or [item.get("role") for item in messages[1:]] != ["system", "user"]):
        raise ValueError("saved selection original provider message/schema shape is unknown")
    route = frozen["extract"]
    config = LlmConfig.from_mapping(json.loads((root / "config/13_llm.json").read_text())["llm"])
    if (logical_route_snapshot(config, route["name"]) != route
        and logical_route_snapshot(config, route["name"], member_timeout_envelope=True) != route):
        raise ValueError("original selection provider config is unavailable; cannot recover its request hash")
    profile = config.profiles[attempt["profile"]]
    payload = wire["request"]
    output_field = profile.max_output_tokens_field
    if output_field not in payload or payload.get("response_format") != {"type": "json_object"}:
        raise ValueError("original selection physical request shape is unknown")
    request_identity = dict(profile=profile.name, provider=profile.provider, model=attempt["model"],
        messages=messages[1:], schema=normalize_schema(schema), schema_name="select_profile_sections",
        schema_version="company_profile_workpaper_wire.v1", mode="json_object",
        temperature=payload.get("temperature"), reasoning_effort=payload.get("reasoning_effort"),
        max_output_tokens=payload[output_field], max_output_tokens_field=output_field)
    if profile.stream:
        request_identity.update(stream=True, stream_include_usage=profile.stream_include_usage)
    request_hash = stable_hash(request_identity)
    semantic_id = f"{context['work_id']}:workpaper:sections" + (":compact" if "prior_selected_section_ids" in request else "")
    selection = dict(purpose="select_profile_sections", request_id=semantic_id,
        contract_status="accepted", finish_reason="stop", raw_content=raw,
        request_hash=request_hash, response_hash=_sha(raw.encode()), response_payload=selected,
        logical_profile=route["name"], route_fingerprint=route["route_fingerprint"],
        reasoning_effort=wire["request"].get("reasoning_effort"),
        model=attempt["model"], reported_model=wire["response"].get("model"),
        source_label=attempt["source_label"], selected_profile=attempt["profile"], usage=attempt.get("usage") or {})
    resume = dict(mode="selection_only", report=report.model_dump(mode="json"), document_version=report.document_version,
                  selection_receipt=selection, selection_response=selected, original_processing_identity=original)
    identity = {"workpaper_extraction_resume_hash": _sha(json.dumps(resume, ensure_ascii=False, sort_keys=True).encode())}
    return SavedDraftInput(report, pages, str(source_path), identity, resume)


def load_saved_draft_input(plan: Any, root: Path) -> SavedDraftInput:
    """Project old wire/ledger attribution, not a new model result or JSON repair."""
    if getattr(plan, "consumption_mode", None) in {"local_complete_response", "local_accepted_binding_response"}:
        return _load_complete_saved_input(plan, root)
    saved = plan.saved_draft
    checkpoint = _read(saved.checkpoint, root)
    selection_wire = _read(saved.selection_receipt, root)
    failed_wire = _read(saved.failed_receipt, root)
    ledger = _read(saved.ledger, root)
    report = ReportIdentity.model_validate(checkpoint["report"])
    if (plan.instrument_ids != (report.instrument_id,)
        or plan.document_versions != {report.instrument_id: report.document_version}
        or not checkpoint.get("work_id") or checkpoint.get("workpaper") is not None):
        raise ValueError("local plan scope differs from the original failed workpaper")
    source_path = root / Path(checkpoint["source_pdf_path"])
    if _sha(source_path.read_bytes()) != report.document_version:
        raise ValueError("source PDF hash differs from the bound report")
    original = dict(checkpoint["execution"]["input_identity"]["processing_identity"])
    schema_only = getattr(plan, "consumption_mode", "local_format_only") == "local_enrichment_schema_only"
    if (original.get("reading_strategy") != "chapter_workpaper_v1"
        or original.get("execution_mode") != "provider"):
        raise ValueError("local saved workpaper requires its real original reading identity")
    selection_request, selection_raw, selection_attempt = _wire(selection_wire, ledger, saved.selection_sequence)
    failed_request, failed_raw, failed_attempt = _wire(failed_wire, ledger, saved.failed_sequence)
    if (selection_request.get("report") != report.model_dump(mode="json")
        or failed_request.get("report") != report.model_dump(mode="json")
        or selection_attempt.get("error_code")
        or (not schema_only and failed_attempt.get("error_code") != "response_parse_error")):
        raise ValueError("saved source/accepted selection/rejected extraction binding differs")
    if schema_only:
        from .workpaper_enrichment import WorkpaperEnrichmentPlan
        from .workpaper_llm import normalize_retained_enrichment_unread
        from .workpaper import WorkpaperDraftResponse, normalize_workpaper_draft

        enrichment = WorkpaperEnrichmentPlan.model_validate(original.get("workpaper_enrichment"))
        if (enrichment.report != report or failed_attempt.get("error_code")
            or failed_request.get("targeted_reading") != {"targets": [t.model_dump(mode="json") for t in enrichment.targets]}):
            raise ValueError("saved schema consumption requires the original explicit enrichment request")
        normalized, _ = normalize_retained_enrichment_unread(failed_raw, [t.element for t in enrichment.targets])
        WorkpaperDraftResponse.model_validate(normalize_workpaper_draft(normalized))
    selected = json.loads(selection_raw)
    SectionSelection.model_validate(selected)
    scope = WorkpaperReadingScope.model_validate(failed_request["reading_scope"])
    # The original packet owner can skip selected sections whose headings cannot
    # be located in PDF layout. Exact retained wire bytes are checked again
    # against that owner's reconstructed packet before consuming any facts.
    if (not {s.section_id for s in scope.sections}.issubset(selected["selected_section_ids"])
        or not isinstance(failed_request.get("source_text"), str)):
        raise ValueError("saved extraction scope differs from accepted selection")
    def author(attempt):
        return {"model": attempt["model"], "source_label": attempt["source_label"],
                "selected_profile": attempt["profile"], "usage": attempt.get("usage") or {}}
    selection = {"purpose": "select_profile_sections", "request_id": selection_attempt["logical_request_id"],
        "contract_status": "accepted", "finish_reason": "stop", "raw_content": selection_raw,
        "response_hash": _sha(selection_raw.encode()), "response_payload": selected, **author(selection_attempt)}
    failed = {"purpose": "extract_profile_workpaper", "request_id": failed_attempt["logical_request_id"],
        "contract_status": "rejected", "finish_reason": "stop", "response_hash": _sha(failed_raw.encode()),
        "scope_kind": "selected_source_sections", "section_ids": [s.section_id for s in scope.sections],
        **author(failed_attempt)}
    resume = {"mode": "local_enrichment_schema_only" if schema_only else "local_format_only", "document_version": report.document_version,
        "selection_receipt": selection, "selection_response": selected,
        "failed_response": {"content": failed_raw, "content_sha256": _sha(failed_raw.encode()), "finish_reason": "stop"},
        "failed_call": failed, "original_processing_identity": original,
        "expected_source_packet_sha256": _sha(json.dumps({
            "reading_scope": failed_request["reading_scope"], "source_text": failed_request["source_text"],
        }, ensure_ascii=False, sort_keys=True).encode())}
    identity = {k: v for k, v in original.items() if k not in {
        "workpaper_review_policy", "workpaper_review_execution", "quality_review_profile", "repair_profile",
        "review_max_output_tokens", "workpaper_review_recovery", "review_existing_draft_hash", "review_resume_hash",
    }}
    identity.update(local_format_only=True, workpaper_extraction_resume_hash=_sha(
        json.dumps(resume, ensure_ascii=False, sort_keys=True).encode()))
    return SavedDraftInput(report, tuple(checkpoint["pages"]), str(source_path), identity, resume)


def _load_complete_saved_input(plan: Any, root: Path) -> SavedDraftInput:
    """Read a new derived descriptor; never pretend it is the deleted checkpoint."""
    from types import SimpleNamespace
    from .workpaper import (
        BUSINESS_ROLE_REVIEW_FLAG, SOURCE_ACQUISITION_FLAG, SOURCE_ACQUISITION_POLICY,
        SOURCE_FOLLOW_UP_FLAG, WorkpaperGenerationMetadata,
    )
    from .workpaper_llm import workpaper_processing_identity, _strict_workpaper_json
    from .workpaper_metric_format import METRIC_FORMAT_FLAG

    saved = plan.saved_draft
    accepted_binding = plan.consumption_mode == "local_accepted_binding_response"
    descriptor = _read(saved.source_descriptor, root)
    if (set(descriptor) != {"schema_version", "report", "source_pdf_path", "native_cache", "author_workpaper", "frozen_plan"}
        or descriptor["schema_version"] != "company_profile_saved_complete_source.v1"):
        raise ValueError("explicit complete saved-response source descriptor required")

    def reference(name):
        value = descriptor[name]
        if not isinstance(value, dict) or set(value) != {"path", "sha256"}:
            raise ValueError("derived descriptor requires exact file/hash references")
        return SimpleNamespace(**value)

    report = ReportIdentity.model_validate(descriptor["report"])
    if (plan.instrument_ids != (report.instrument_id,)
        or plan.document_versions != {report.instrument_id: report.document_version}):
        raise ValueError("local complete scope differs from source report")
    source_path = root / descriptor["source_pdf_path"]
    if _sha(source_path.read_bytes()) != report.document_version:
        raise ValueError("source PDF hash differs from the bound report")
    cache_ref = reference("native_cache")
    cache_bytes = (root / cache_ref.path).read_bytes()
    if _sha(cache_bytes) != cache_ref.sha256:
        raise ValueError("saved native cache hash differs")
    cache = json.loads(gzip.decompress(cache_bytes) if cache_bytes.startswith(b"\x1f\x8b") else cache_bytes)
    if (cache.get("source_content_hash") != report.document_version
        or not isinstance(cache.get("pages"), list) or not cache["pages"]
        or any(not isinstance(p, dict) for p in cache["pages"])):
        raise ValueError("saved native cache belongs to another report or has no pages")
    author = _read(reference("author_workpaper"), root)
    generation = WorkpaperGenerationMetadata.model_validate(author["generation"])
    if ReportIdentity.model_validate(author["report"]) != report:
        raise ValueError("saved author belongs to another report")
    checkpoint = None
    if accepted_binding:
        checkpoint_ref = author.get("binding_failure_checkpoint") or {}
        if set(checkpoint_ref) != {"path", "sha256"}:
            raise ValueError("accepted binding consumption requires the original failed checkpoint")
        checkpoint = _read(SimpleNamespace(**checkpoint_ref), root)
    frozen = _read(reference("frozen_plan"), root)
    if (frozen.get("document_versions") != plan.document_versions
        or frozen.get("instrument_ids") != list(plan.instrument_ids)
        or frozen.get("knowledge_cutoff") != plan.knowledge_cutoff.isoformat()
        or frozen.get("authorization_status") != "authorized"):
        raise ValueError("saved author plan/report binding differs")
    ledger = _read(saved.ledger, root)
    wire_rows = []
    for ref, sequence, call in (
        (saved.selection_receipt, saved.selection_sequence, generation.selection),
        (saved.failed_receipt, saved.failed_sequence, generation.extraction),
    ):
        wire = _read(ref, root)
        attempts = [a for a in ledger.get("attempts", ()) if a.get("sequence") == sequence]
        if len(attempts) != 1:
            raise ValueError("saved complete response has no unique physical attempt")
        attempt = attempts[0]
        choices = wire.get("response", {}).get("choices", ())
        if len(choices) != 1 or wire.get("status_code") != 200:
            raise ValueError("saved complete response requires one successful physical response")
        choice = choices[0]
        raw = choice.get("message", {}).get("content")
        if (attempt.get("status") != "success" or attempt.get("error_code")
            or attempt.get("finish_reason") != "stop" or choice.get("finish_reason") != "stop"
            or not isinstance(raw, str) or not raw
            or _sha(raw.encode()) != (attempt.get("stream_summary") or {}).get("content_sha256")
            or call.response_hash != _sha(raw.encode())
            or call.request_id != (f"{checkpoint['work_id']}:workpaper:" +
                ("sections" if call.purpose == "select_profile_sections" else "extract")
                if accepted_binding else attempt.get("logical_request_id"))
            or call.model != attempt.get("model") or wire.get("request", {}).get("model") != call.model
            or call.source_label != attempt.get("source_label") or not call.source_label
            or call.selected_profile != attempt.get("profile") or not call.selected_profile
            or call.usage.model_dump(exclude_none=True) != attempt.get("usage")):
            raise ValueError("saved complete content/author differs from original ledger")
        usage = wire["response"].get("usage") or {}
        for field, supplier_field in (("total_tokens", "total_tokens"), ("input_tokens", "prompt_tokens"), ("output_tokens", "completion_tokens")):
            expected = (attempt.get("usage") or {}).get(field)
            if expected is not None and usage.get(field, usage.get(supplier_field)) != expected:
                raise ValueError("saved complete supplier usage differs from ledger")
        members = frozen["extract"].get("members") or [frozen["extract"]]
        if not any(m["name"] == call.selected_profile and m["model"] == call.model and m["host"] == wire.get("host") for m in members):
            raise ValueError("saved complete author is outside the frozen extraction plan")
        payloads = [_strict_workpaper_json(m["content"]) for m in wire["request"].get("messages", ()) if m.get("role") == "user"]
        if len(payloads) != 1 or payloads[0].get("report") != report.model_dump(mode="json"):
            raise ValueError("saved complete request report differs")
        wire_rows.append((payloads[0], raw, call.model_copy(update={"reported_model": wire["response"].get("model")}), attempt))
    selection_request, selection_raw, selection_call, selection_attempt = wire_rows[0]
    request, raw, failed_call, failed_attempt = wire_rows[1]
    if (selection_call.contract_status != "accepted"
        or failed_call.contract_status != ("accepted" if accepted_binding else "rejected")
        or selection_request.get("section_guide_version") != generation.section_guide_version
        or request.get("workpaper_prompt_version") != generation.prompt_version
        or generation.section_guide_version != frozen.get("section_guide_version")):
        raise ValueError("saved complete original rejection or author policy differs")
    from .workpaper import BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
    if request.get(BUSINESS_ROLE_REVIEW_FLAG) != BUSINESS_ROLE_INDEPENDENT_CORE_POLICY:
        raise ValueError("complete saved input requires its explicit independent narrative author policy")
    original = workpaper_processing_identity(real=True, review=True, review_profile=frozen["review"]["name"],
        subject_scope_limits=frozen.get("subject_scope_limits", False),
        business_role_review_policy=request[BUSINESS_ROLE_REVIEW_FLAG])
    original.update(prompt_version=generation.prompt_version, preprocessing_version=generation.preprocessing_version,
        section_guide_version=generation.section_guide_version, logical_request_timeout_seconds=frozen["budget"]["logical_seconds"])
    if accepted_binding:
        observed = checkpoint.get("execution", {}).get("input_identity", {}).get("processing_identity")
        if (checkpoint.get("workpaper") is not None or checkpoint.get("workpaper_packet") is not None
            or ReportIdentity.model_validate(checkpoint["report"]) != report
            or not isinstance(observed, dict) or observed.get("execution_mode") != "provider"
            or observed.get("prompt_version") != generation.prompt_version
            or observed.get("preprocessing_version") != generation.preprocessing_version
            or observed.get("section_guide_version") != generation.section_guide_version
            or observed.get("task_route_snapshots") != [frozen["extract"], frozen["review"]]
            or observed.get("logical_request_timeout_seconds") != frozen["budget"]["logical_seconds"]):
            raise ValueError("accepted binding source/processing identity differs from failed checkpoint")
        original = dict(observed)
    if generation.local_metric_format_policy:
        original[METRIC_FORMAT_FLAG] = generation.local_metric_format_policy
    if frozen.get("source_gap_follow_up"):
        original[SOURCE_ACQUISITION_FLAG] = SOURCE_ACQUISITION_POLICY
        original[SOURCE_FOLLOW_UP_FLAG] = True
    selected = _strict_workpaper_json(selection_raw)
    SectionSelection.model_validate(selected)
    scope = WorkpaperReadingScope.model_validate(request["reading_scope"])
    if (not {s.section_id for s in scope.sections} <= set(selected["selected_section_ids"])
        or tuple(s.section_id for s in scope.sections) != failed_call.section_ids
        or not isinstance(request.get("source_text"), str)):
        raise ValueError("saved complete extraction scope differs from original selection")
    selection = {**selection_call.model_dump(mode="json", exclude_none=True), "raw_content": selection_raw,
        "response_payload": selected, "original_physical_attempt": selection_attempt}
    resume = {"mode": plan.consumption_mode, "document_version": report.document_version,
        "selection_receipt": selection, "selection_response": selected,
        "failed_response": {"content": raw, "content_sha256": _sha(raw.encode()), "finish_reason": "stop"},
        "failed_call": failed_call.model_dump(mode="json", exclude_none=True),
        "original_failed_physical_attempt": failed_attempt,
        "original_processing_identity": original,
        "expected_source_packet_sha256": _sha(json.dumps({"reading_scope": request["reading_scope"],
            "source_text": request["source_text"]}, ensure_ascii=False, sort_keys=True).encode()),
        "source_descriptor_sha256": saved.source_descriptor.sha256}
    identity = {k: v for k, v in original.items() if k not in {
        "workpaper_review_policy", "workpaper_review_execution", "quality_review_profile", "repair_profile",
        "review_max_output_tokens", "workpaper_review_recovery", "review_existing_draft_hash", "review_resume_hash",
        SOURCE_FOLLOW_UP_FLAG, "workpaper_explicit_run",
    }}
    identity.update(local_format_only=True, workpaper_extraction_resume_hash=_sha(
        json.dumps(resume, ensure_ascii=False, sort_keys=True).encode()))
    if accepted_binding:
        identity["local_complete_consumption_policy"] = "accepted_binding_response.v1"
    return SavedDraftInput(report, tuple(cache["pages"]), str(source_path), identity, resume)
