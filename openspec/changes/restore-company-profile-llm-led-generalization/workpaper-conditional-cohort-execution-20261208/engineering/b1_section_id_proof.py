"""6.HF B1 saved HE selection + native/PDF through current run_workpaper.

Replays ONLY the actual saved selection, stops at extraction input. No new model
response, task, profile, DB, PDF/native copy or mutation of HE original evidence.
"""
from __future__ import annotations

import gzip
import hashlib
import importlib.util
import json
import os
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = Path(__file__).resolve().parents[5]
ROOT = REPO / 'data/QuoteBak/company-profile-6hc-b2-6he-run-V8RZfAPr'


def bootstrap(scratch):
    path = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207/engineering/live_operator.py'
    spec = importlib.util.spec_from_file_location('hf_original_bootstrap', path)
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    helper.bootstrap(REPO, scratch)


def offline(event, args):
    if (event.startswith('socket.') and event not in {'socket.__new__', 'socket.gethostname'}
            or event in {'http.client.connect', 'http.client.send', 'subprocess.Popen', 'os.system', 'os.posix_spawn'}):
        raise PermissionError('6.HF B1 forbids network/providers/subprocesses')


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def request_body(messages):
    decoder = json.JSONDecoder()
    for message in messages:
        if message['role'] != 'user':
            continue
        content = message['content']
        for offset, char in enumerate(content):
            if char != '{':
                continue
            try:
                value, end = decoder.raw_decode(content[offset:])
            except ValueError:
                continue
            if isinstance(value, dict) and not content[offset + end:].strip() and 'sections' in value:
                return value
    raise ValueError('original selection input not found')


def prove():
    from tests.unit.test_research.test_company_profile_6hf_section_id_consumption import (
        ExtractionInputReady,
        ReplaySelection,
    )
    from research.company_profile.models import ReportIdentity
    from research.company_profile.workpaper_llm import run_workpaper
    from research.company_profile.workpaper_sections import (
        SectionSelection,
        canonicalize_section_selection,
        index_sections,
        selected_pages,
    )

    base = ROOT / 'companies/600787.SH'
    checkpoint = base / 'output/company_profile_common_core.v1/checkpoints/bp-work-32bc9b1822283fc90777c48f.json'
    receipt = base / 'checkpoints/executions/6hc-ordinary-600787.SH/receipts/001.json'
    native_info = read(ROOT / 'seal.json')['native']['600787.SH']
    native_path = Path(native_info['artifact_path'])
    pdf = Path(native_info['source_pdf'])
    protected = [checkpoint, receipt, native_path, pdf, base / 'business-terminal.json',
                 ROOT / 'app/research/company_profile/workpaper_sections.py',
                 ROOT / 'app/research/company_profile/workpaper_llm.py']
    before = {str(path): sha(path) for path in protected}
    assert before[str(native_path)] == native_info['artifact_sha256']
    assert before[str(pdf)] == native_info['content_hash']
    saved = read(checkpoint)
    pages = json.loads(gzip.decompress(native_path.read_bytes()))['pages']
    original = read(receipt)
    response = json.loads(original['response']['choices'][0]['message']['content'])
    supplied = request_body(original['request']['messages'])
    index = index_sections(pages, nested_parenthetical_items=True, include_report_definitions=True)
    assert len(index) == len(supplied['sections']) == 1325
    raw_selection = SectionSelection.model_validate(response)
    effective = canonicalize_section_selection(index, raw_selection)
    by_id = {section.section_id: section for section in index}
    aliases = dict(zip(raw_selection.selected_section_ids, effective.selected_section_ids))
    assert aliases['section-01062'] == 'section-1062'
    assert aliases['section-01270'] == 'section-1270'
    try:
        selected_pages(index, raw_selection)
    except ValueError as exc:
        raw_rejection = str(exc)
    else:
        raise AssertionError('raw original alias unexpectedly accepted by strict page selector')

    class ActualSavedSelection(ReplaySelection):
        def workpaper_request(self, **kwargs):
            if kwargs['purpose'] == 'select_profile_sections':
                assert kwargs['payload']['sections'] == supplied['sections']
                assert kwargs['payload']['report'] == supplied['report']
            return super().workpaper_request(**kwargs)

    replay = ActualSavedSelection(response)
    identity = dict(saved['execution']['input_identity']['processing_identity'])
    # Explicit offline replay, not a real provider execution; all source/index/
    # layout/limit parameters remain original. No draft/response is fabricated.
    identity['execution_mode'] = 'offline_fake'
    response_before = digest(response)
    try:
        run_workpaper(report=ReportIdentity.model_validate(saved['report']), pages=pages,
                      processing_identity=identity, provider=replay,
                      work_id='6hf-b1-saved-selection-only', source_pdf_path=str(pdf))
    except ExtractionInputReady:
        extraction = replay.calls[-1]['payload']
    else:
        raise AssertionError('offline selection replay must stop before extraction response')
    assert [call['purpose'] for call in replay.calls] == ['select_profile_sections', 'extract_profile_workpaper']
    bounds = [section['section_id'] for section in extraction['reading_scope']['sections']]
    assert set(bounds) <= set(effective.selected_section_ids)
    assert {'section-1062', 'section-1270'} <= set(bounds)
    assert response_before == digest(response)
    assert before == {str(path): sha(path) for path in protected}
    ledger = read(base / 'checkpoints/executions/6hc-ordinary-600787.SH/budget.json')
    return dict(state='saved_selection_consumed_to_extraction_input_only',
        old_HE_failure_preserved=True, original_sha256=before,
        source_sha256={str(REPO / path): sha(REPO / path) for path in
            ('research/company_profile/workpaper_sections.py', 'research/company_profile/workpaper_llm.py')},
        actual_supplied_heading_count=len(supplied['sections']), index_equals_actual_supplied=True,
        raw_selected_ids=list(raw_selection.selected_section_ids), effective_selected_ids=list(effective.selected_section_ids),
        alias_targets={key: dict(section_id=value, title=by_id[value].section_path[-1])
                       for key, value in aliases.items() if key != value},
        raw_strict_selector_rejection=raw_rejection, actual_source_scope=extraction['reading_scope'],
        extraction_input_source_text_sha256=hashlib.sha256(extraction['source_text'].encode()).hexdigest(),
        source_text_characters=len(extraction['source_text']),
        old_resources=dict(physical=ledger['physical_requests'], tokens=ledger['charged_tokens']),
        new_supplier_calls=0, DNS_or_HTTP=0, extraction_responses=0, profiles_written=0,
        saved_selection_replays=1, extraction_input_stop=1,
        limitation='Proves ID/lookup/layout/packet consumption only. No extraction/review/model semantics or HE quality success claimed.')


if __name__ == '__main__':
    sys.dont_write_bytecode = True
    sys.addaudithook(offline)
    with tempfile.TemporaryDirectory(prefix='company-profile-6hf-b1-real-saved-proof-', dir=os.environ['TMPDIR']) as scratch:
        bootstrap(Path(scratch))
        result = prove()
    destination = HERE / 'b1-section-id-consumption.json'
    with destination.open('x') as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
    print(json.dumps({'state': result['state'], 'proof': str(destination), 'supplier_calls': 0}))
