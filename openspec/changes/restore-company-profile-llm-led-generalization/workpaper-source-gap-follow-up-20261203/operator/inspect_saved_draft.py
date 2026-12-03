"""Offline reconsumption of the failed public response; never a new model result."""
import hashlib
import json
from pathlib import Path
import socket
import sys

ROOT = Path(__file__).resolve().parent
OUT = Path('/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-source-gap-follow-up-20261203')


def offline(*args, **kwargs):
    raise AssertionError('saved response inspection is offline')


socket.getaddrinfo = socket.create_connection = offline
socket.socket.connect = offline
sys.path.insert(0, '/home/python/Quote')

from research.company_profile.models import ReportIdentity
from research.company_profile.workpaper import (
    WorkpaperDraftResponse, WorkpaperModelCall, WorkpaperGenerationMetadata,
    normalize_workpaper_draft, bind_workpaper_draft, workpaper_validation_context,
    render_workpaper, workpaper_elements,
)
from research.company_profile.workpaper_sections import (
    SectionSelection, index_sections, selected_pages, extract_selected_layout, build_section_packet,
)

read = lambda p: json.loads(Path(p).read_text())
sha = lambda p: hashlib.sha256(Path(p).read_bytes()).hexdigest()
dump = lambda v: json.dumps(v, ensure_ascii=False, indent=2, default=str) + '\n'
checkpoint = read(next((ROOT / 'output/company_profile_common_core.v1/checkpoints').glob('*.json')))
ledger = read(ROOT / 'checkpoint/executions/6gp-20261203-G-once/budget.json')
wires = [read(ROOT / f'checkpoint/executions/6gp-20261203-G-once/receipts/{n:03}.json') for n in (1, 2)]
def verified_wire(wire, sequence):
    attempt, = [a for a in ledger['attempts'] if a['sequence'] == sequence]
    choice, = wire['response']['choices']
    text = choice['message']['content']
    assert wire['status_code'] == 200 and choice['finish_reason'] == 'stop'
    assert hashlib.sha256(text.encode()).hexdigest() == attempt['stream_summary']['content_sha256']
    assert wire['request']['model'] == attempt['model'] and attempt['source_label'] and attempt['logical_request_id']
    assert wire['response']['usage']['total_tokens'] == attempt['usage']['total_tokens']
    # The response may report a canonical upstream version rather than its route alias.
    payload, = [json.loads(m['content']) for m in wire['request']['messages'] if m['role'] == 'user']
    return payload, text, attempt


selection_input, selection_text, selection_attempt = verified_wire(wires[0], 1)
extraction_input, extraction_text, extraction_attempt = verified_wire(wires[1], 2)
assert extraction_attempt['status'] == 'success'  # Transport completed; the later business decoder rejected it.
assert 'narrative_facts' in read(ROOT / 'result.json')['first_read']['drain']['semantic']['errors'][0]['error']
report = ReportIdentity.model_validate(checkpoint['report'])
assert selection_input['report'] == extraction_input['report'] == report.model_dump(mode='json')
assert sha(Path(checkpoint['source_pdf_path'])) == report.document_version
identity = checkpoint['execution']['input_identity']['processing_identity']
sections = index_sections(checkpoint['pages'], legacy_numbered_only=False, exclude_footer_labels=True,
    nested_parenthetical_items=True, include_report_definitions=True)
selection = SectionSelection.model_validate_json(selection_text)
by_id = {s.section_id: s for s in sections}
pages = extract_selected_layout(Path(checkpoint['source_pdf_path']).read_bytes(), selected_pages(sections, selection),
    native_pages=checkpoint['pages'], section_bounds=tuple(by_id[sid] for sid in selection.selected_section_ids),
    preserve_note_markers=True)
packet = build_section_packet(report, pages, sections, selection, remap_layout=True,
    max_characters=500000, skip_unlocatable_sections=True, preserve_note_markers=True)
assert packet.reading_scope.model_dump(mode='json') == extraction_input['reading_scope']
assert packet.model_text() == extraction_input['source_text'], 'reconstructed source differs from actual wire'
raw = json.loads(extraction_text)
normalized = normalize_workpaper_draft(raw,
    business_role_policy=identity['workpaper_business_role_review_policy'],
    metric_format_policy=identity['workpaper_metric_format_policy'], prompt_version=identity['prompt_version'])
response = WorkpaperDraftResponse.model_validate_json(json.dumps(normalized),
    context=workpaper_validation_context(identity['prompt_version'], identity['workpaper_metric_format_policy']))


def call(attempt, raw_content, purpose, scope, ids, physical_pages=()):
    return WorkpaperModelCall(purpose=purpose, request_id=attempt['logical_request_id'],
        request_hash=attempt['logical_request_id'], response_hash=hashlib.sha256(raw_content.encode()).hexdigest(),
        source_label=attempt['source_label'], model=attempt['model'], selected_profile=attempt['profile'],
        contract_status='rejected' if purpose == 'extract_profile_workpaper' else 'accepted',
        finish_reason='stop', usage=attempt['usage'], scope_kind=scope, section_ids=ids,
        physical_pages=physical_pages, heading_count=len(sections) if scope == 'report_heading_index' else None)


generation = WorkpaperGenerationMetadata(prompt_version=identity['prompt_version'],
    preprocessing_version=identity['preprocessing_version'], section_guide_version=identity['section_guide_version'],
    local_metric_format_policy=identity['workpaper_metric_format_policy'],
    selection=call(selection_attempt, selection_text, 'select_profile_sections', 'report_heading_index', tuple(by_id)),
    extraction=call(extraction_attempt, extraction_text, 'extract_profile_workpaper', 'selected_source_sections',
        tuple(s.section_id for s in packet.reading_scope.sections),
        tuple(sorted({span.page for e in packet.evidence for span in e.source_spans}))))
paper = bind_workpaper_draft(response, report=report, reading_scope=packet.reading_scope,
    evidence=packet.evidence, generation=generation)
paper.validate_pages(pages)
entries = [f for element in workpaper_elements(paper).values() for f in element.facts]
receipt = {'state': 'saved_response_locally_consumed_pending_source_review',
    'original_execution_state': 'incomplete', 'new_supplier_requests': 0, 'api_publication': False,
    'actual_extraction_contract_status': generation.extraction.contract_status,
    'source_packet_equal_to_original_wire': True, 'response_sha256': generation.extraction.response_hash,
    'raw_characters': len(extraction_text), 'facts': len(entries), 'metrics': sum(len(f.metrics) for f in entries),
    'normalizer_source_sha256': sha(Path('/home/python/Quote/research/company_profile/workpaper.py')),
    'source_review': 'not_started', 'source_requests': [], 'source_outcomes': [],
    'models': [{'requested': w['request']['model'], 'reported': w['response']['model']} for w in wires],
    'formal_accuracy': 'not_assessed', 'remaining_core_question': '各主要业务具体取得何种手续费、佣金、融资利息或投资收益；当前仅按业务分部描述收入来源。'}
(OUT / 'local-consumption.json').write_text(dump(receipt))
(OUT / 'recovered-draft.json').write_text(paper.model_dump_json(indent=2) + '\n')
(OUT / 'recovered-draft.md').write_text('# 国海证券：保存响应本地恢复的待核稿\n\n原运行失败及抽取拒绝状态保留；本文件不是新的成功首发、源审稿或API发布版本。下列内容尚未经本轮独立模型源审，不据此计算准确率。\n\n' + render_workpaper(paper))
print(dump(receipt))
