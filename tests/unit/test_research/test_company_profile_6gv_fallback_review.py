"""6.GV fallback source binding and explicitly controlled offline review.

The saved-input runner calls exercise_saved_runtime with immutable real inputs.
Controlled replies prove execution only; they are never historical model replies.
"""
from copy import deepcopy
import hashlib
import json

import pytest

from research.company_profile import workpaper_review as owner
from research.company_profile.runtime import (
    CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3,
    CompanyProfileStageRuntime,
)
from research.company_profile.workpaper import WorkpaperGenerationMetadata, workpaper_elements
from research.company_profile.workpaper_llm import (
    CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION as V9,
    TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION as V10,
    NESTED_NUMBERING_PREPROCESSING_VERSION, _model_call,
)
from research.company_profile.workpaper_sections import TABLE_COLUMN_UNCERTAINTY_TRANSCRIPTION_SUFFIX as SUFFIX
from tests.unit.test_research.test_company_profile_workpaper import PAGES
from tests.unit.test_research.test_company_profile_workpaper_review import material

BASES = ('shared-pdf-layout-with-native-fallback.v2',
         'shared-pdf-layout-with-native-fallback.structured-notes.v3')


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('B4 forbids network and live model calls')
    monkeypatch.setattr('socket.getaddrinfo', denied)
    monkeypatch.setattr('socket.create_connection', denied)
    monkeypatch.setattr('socket.socket.connect', denied)


def seed_fixture(tmp_path, transcription, guide):
    paper, *_ = material()
    pdf = tmp_path / 'controlled.pdf'
    pdf.write_bytes(b'controlled PDF bytes; extraction is replaced in this unit test')
    version = hashlib.sha256(pdf.read_bytes()).hexdigest()
    generation = WorkpaperGenerationMetadata(prompt_version='controlled',
        preprocessing_version=NESTED_NUMBERING_PREPROCESSING_VERSION,
        section_guide_version=guide,
        selection=_model_call((), purpose='select_profile_sections', request_id='controlled-select'),
        extraction=_model_call((), purpose='extract_profile_workpaper', request_id='controlled-extract',
            section_ids=tuple(s.section_id for s in paper.reading_scope.sections),
            pages=tuple(sorted({s.page for e in paper.evidence for s in e.source_spans}))))
    paper = paper.model_copy(update={
        'report': paper.report.model_copy(update={'document_version': version}),
        'evidence': tuple(e.model_copy(update={'document_version': version}) for e in paper.evidence),
        'reading_scope': paper.reading_scope.model_copy(update={'transcription_version': transcription}),
        'generation': generation,
    })
    return paper, pdf


@pytest.mark.parametrize('base', BASES)
@pytest.mark.parametrize('suffix,guide,expected', [
    ('', None, True), ('', V9, True), ('', V10, True), (SUFFIX, V10, True),
    (SUFFIX, V9, False), ('.table-column-uncertainty.v11', V10, False),
    (SUFFIX + '.unknown', V10, False), (SUFFIX + SUFFIX, V10, False),
])
def test_only_registered_variant_reuses_native_without_rewriting_identity(
    tmp_path, monkeypatch, base, suffix, guide, expected,
):
    paper, pdf = seed_fixture(tmp_path, base + suffix, guide)
    before = paper.model_dump_json()
    calls = []
    indexed = []
    original_index = owner.index_sections
    def index(pages, **kwargs):
        indexed.append(kwargs)
        return original_index(pages, **kwargs)
    def extract(content, numbers, **kwargs):
        calls.append(kwargs)
        return PAGES
    monkeypatch.setattr(owner, 'extract_selected_layout', extract)
    monkeypatch.setattr(owner, 'index_sections', index)
    rebound, packet, pages = owner.seed_material(paper, report=paper.report,
        source_pdf_path=pdf, real=False, native_pages=PAGES)
    assert (calls[0]['native_pages'] is PAGES) is expected
    assert bool(calls[0].get('section_bounds')) is expected
    assert bool(indexed) is expected
    if expected:
        assert indexed[0]['nested_parenthetical_items'] is True
        assert indexed[0]['include_report_definitions'] is (guide in {V9, V10})
    assert packet.reading_scope == rebound.reading_scope == paper.reading_scope
    assert rebound.generation == paper.generation
    assert rebound.evidence == paper.evidence and pages == PAGES
    assert paper.model_dump_json() == before


def test_unknown_base_cannot_borrow_registered_suffix(tmp_path, monkeypatch):
    paper, pdf = seed_fixture(tmp_path, 'unknown-native-version' + SUFFIX, V10)
    def extract(content, numbers, **kwargs):
        assert kwargs['native_pages'] is None
        assert 'section_bounds' not in kwargs
        return PAGES
    monkeypatch.setattr(owner, 'extract_selected_layout', extract)
    owner.seed_material(paper, report=paper.report, source_pdf_path=pdf, real=False, native_pages=PAGES)


@pytest.mark.parametrize('change', ['quote', 'offset', 'index', 'pdf'])
def test_source_binding_still_rejects_changed_inputs(tmp_path, monkeypatch, change):
    paper, pdf = seed_fixture(tmp_path, BASES[1] + SUFFIX, V10)
    payload = paper.model_dump(mode='json')
    if change == 'quote':
        span = payload['evidence'][0]['source_spans'][0]
        span['quote'] = 'X' + span['quote'][1:]
    elif change == 'offset':
        payload['evidence'][0]['source_spans'][0]['start'] += 1
        payload['evidence'][0]['source_spans'][0]['end'] += 1
    elif change == 'index':
        payload['reading_scope']['sections'][0]['section_id'] = 'section-999999'
    else:
        pdf.write_bytes(b'changed PDF')
    monkeypatch.setattr(owner, 'extract_selected_layout', lambda *args, **kwargs: PAGES)
    with pytest.raises(ValueError):
        owner.seed_material(payload, report=paper.report, source_pdf_path=pdf, real=False, native_pages=PAGES)


class ControlledReview:
    """In-memory transport only; explicitly distinct from original receipts."""
    offline_only = True

    def __init__(self, replies):
        self.replies = list(replies)
        self.calls = []
        self.workpaper_receipts = []

    def workpaper_request(self, **kwargs):
        self.calls.append(kwargs)
        expected, reply = self.replies.pop(0)
        assert kwargs['purpose'] == expected
        raw = json.dumps(reply, ensure_ascii=False)
        self.workpaper_receipts.append(dict(request_id=kwargs['request_id'], purpose=expected,
            request_hash=hashlib.sha256(json.dumps(kwargs['payload'], ensure_ascii=False).encode()).hexdigest(),
            response_hash=hashlib.sha256(raw.encode()).hexdigest(), raw_content=raw,
            response_payload=reply, contract_status='accepted', finish_reason='stop',
            source_label='controlled-offline-B4', model='no-model', usage={}))
        return reply


def exercise_saved_runtime(case, root, final_mode='accept'):
    """Saved checkpoint -> actual runtime/seed/review/repair/final -> original writer.

    No DB or live gateway is constructed. Only the three absent external replies
    are controlled. Source validation, review decisions and persistence are real.
    """
    seed = case['seed']
    facts = {f.fact_id: (name, f) for name, e in workpaper_elements(seed).items() for f in e.facts}
    name, target = next((name, fact) for name, fact in facts.values() if not fact.metrics)
    candidate = target.model_dump(mode='json')
    candidate['text'] += '（受控离线传输验证，未做真实语义核验。）'
    initial = dict(reviewed_fact_ids=list(facts), findings=[dict(finding_id='controlled-b4',
        element=name, severity='material', issue_type='other', action='correct',
        affected_fact_id=target.fact_id, evidence_ids=list(target.evidence_ids),
        explanation='受控离线问题，仅验证保存输入后段，不代表真实模型意见。')])
    check = dict(fact_id=target.fact_id, accepted=final_mode != 'reject',
        evidence_ids=['unknown-evidence'] if final_mode == 'unknown_evidence' else list(target.evidence_ids),
        explanation='受控自身终核，仅验证采用条件。')
    final = dict(checked_fact_ids=[target.fact_id], checks=[] if final_mode == 'missing_check' else [check])
    provider = ControlledReview([
        ('review_profile_workpaper', initial),
        ('repair_profile_workpaper', {'repaired_facts': [candidate]}),
        ('verify_profile_workpaper_repair', final),
    ])
    identity = deepcopy(case['cp']['execution']['input_identity']['processing_identity'])
    original_identity = deepcopy(identity)
    identity['execution_mode'] = 'offline_fake'
    writer = CompanyProfileResearchWriter(root / 'output')
    # Load the saved checkpoint through the runtime's own hydration path.
    checkpoint = writer.output_root / 'checkpoints' / (case['cp']['work_id'] + '.json')
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.write_text(json.dumps(case['cp'], ensure_ascii=False))
    runtime = CompanyProfileStageRuntime(writer=writer, provider=provider)
    item = dict(work_id=case['cp']['work_id'], processing_identity=identity)
    for stage in ('semantic', 'verify', 'publish'):
        result = runtime.run_stage(stage, item)
        assert result['status'] == 'success', result
    current = CompanyProfileRuntimeRecordV3.model_validate_json(writer.latest_path().read_text())
    review = current.workpaper.quality_review
    assert review.error is None, review.error
    assert len(review.findings) == 1 and len(provider.calls) == 3 and not provider.replies
    finding = review.findings[0]
    assert (finding.resolution == 'corrected_pending_trust') is (final_mode == 'accept')
    assert finding.original_fact == target
    # Rejected candidates remain in audit history, never in the projection.
    assert finding.revised_fact is not None
    assert finding.revised_fact.text == candidate['text']
    assert current.workpaper.evidence == seed.evidence
    assert current.workpaper.reading_scope == seed.reading_scope
    assert current.workpaper.generation == seed.generation
    assert {c['payload']['source_text'] for c in provider.calls} == {case['packet'].model_text()}
    visible = {f.fact_id: f for e in workpaper_elements(current.workpaper).values() for f in e.facts}
    if final_mode == 'accept':
        assert visible[target.fact_id].text == candidate['text'] != target.text
        assert len(visible) == len(facts)
    else:
        assert target.fact_id not in visible
        assert len(visible) == len(facts) - 1
    assert all(visible[fid] == fact for fid, (_, fact) in facts.items() if fid != target.fact_id)
    return dict(final_mode=final_mode, target_fact_id=target.fact_id,
        resolution=finding.resolution, quality_status=review.status,
        controlled_purposes=[c['purpose'] for c in provider.calls],
        visible_fact_count=len(visible), own_final_required=True,
        writer_path=str(writer.latest_path()), original_processing_identity=original_identity,
        offline_processing_identity=identity,
        request_source_text_sha256=hashlib.sha256(case['packet'].model_text().encode()).hexdigest())
