"""6.GV B1 source-fidelity diagnostics, not a repaired PDF-column claim.

The three literal rows are from GU 600131 source-0016, physical page 207.
The original image establishes direct=40 and indirect=empty. Display widths
below demonstrate ambiguity only: they must never become a column matcher.
No test needs the removed runtime, a model, or the original PDF on disk.
"""
import hashlib
import json
import unicodedata

import pytest

from research.company_profile.workpaper import CompanyProfileWorkpaper
from research.company_profile.workpaper_llm import (
    CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION as V9,
    NESTED_NUMBERING_PREPROCESSING_VERSION,
    TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION as V10,
    run_workpaper,
    workpaper_processing_identity,
)
from research.company_profile.workpaper_review import review_workpaper
from research.company_profile.workpaper_sections import (
    SectionPacket,
    SectionSelection,
    TABLE_COLUMN_UNCERTAINTY_FRAME,
    TABLE_COLUMN_UNCERTAINTY_TRANSCRIPTION_SUFFIX,
    build_section_packet,
    index_sections,
)
from tests.unit.test_research.test_company_profile_workpaper import PAGES, _report
from tests.unit.test_research.test_company_profile_workpaper_review import (
    Provider,
    material,
)


HEADER = '   业名称                                                       直接          间接           计处理方法'
ROW = ' 水电有限          县              川县            水电开发                  40               权益法'
CONTEXT = (
    '  合营企业                                                         持股比例(%)              对合营企业或联\n'
    '  或联营企         主要经营地            注册地          业务性质                                   营企业投资的会\n'
    + HEADER + '\n'
    ' 四川福堂          四川省汶川          四川省汶\n'
    + ROW + '\n'
    ' 公司\n'
)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('6.GV B1 forbids network/model calls')

    monkeypatch.setattr('socket.getaddrinfo', denied)
    monkeypatch.setattr('socket.create_connection', denied)
    monkeypatch.setattr('socket.socket.connect', denied)


def test_saved_cjk_padding_has_two_incompatible_column_readings():
    # Byte/character coordinates and common CJK terminal cell widths differ.
    # This is evidence against guessing semantics from either coordinate set.
    def cells_before(text, token):
        return sum(2 if unicodedata.east_asian_width(c) in 'WF' else 1
                   for c in text[:text.index(token)])

    assert (HEADER.index('直接'), HEADER.index('间接'), ROW.index('40')) == (61, 73, 66)
    assert (cells_before(HEADER, '直接'), cells_before(HEADER, '间接'),
            cells_before(ROW, '40')) == (64, 78, 77)
    assert abs(66 - 61) < abs(66 - 73)
    assert abs(77 - 78) < abs(77 - 64)


def test_latin_spacing_control_does_not_have_the_cjk_width_shift():
    header = 'Name       Direct       Indirect'
    row = 'Entity         40               '
    assert all(unicodedata.east_asian_width(c) not in 'WF' for c in header + row)
    assert header.index('Direct') <= row.index('40') < header.index('Indirect')


def test_section_packet_and_disk_shape_preserve_raw_table_and_empty_spaces():
    text = '三、权益情况\n' + CONTEXT
    pages = ({'page': 207, 'text': text},)
    sections = index_sections(pages)
    selection = SectionSelection(selected_section_ids=(sections[0].section_id,),
        rationale='本地原源保真检查', stop_reason='无新增阅读或模型调用')
    packet = build_section_packet(_report(), pages, sections, selection,
        remap_layout=True, preserve_note_markers=True)
    span = packet.evidence[0].source_spans[0]
    assert span.quote == text[span.start:span.end] == text
    assert CONTEXT in packet.model_text()
    restored = SectionPacket.model_validate_json(packet.model_dump_json())
    assert restored == packet
    assert restored.model_text() == packet.model_text()
    assert restored.evidence[0].source_spans[0] == span
    # No guessed holding relationship or replacement value is manufactured.
    assert '直接持股' not in packet.model_text()
    assert '间接持股' not in packet.model_text()


def test_unlocatable_boundary_is_rejected_instead_of_guessing_a_source_slice():
    native = ({'page': 207, 'text': '三、权益情况\n' + CONTEXT},)
    sections = index_sections(native)
    selection = SectionSelection(selected_section_ids=(sections[0].section_id,),
        rationale='边界负例', stop_reason='仅本地诊断')
    with pytest.raises(ValueError, match='layout section boundary cannot be located'):
        build_section_packet(_report(), ({'page': 207, 'text': CONTEXT},),
            sections, selection, remap_layout=True)


@pytest.mark.parametrize('accepted', [True, False])
def test_original_review_repair_final_owners_receive_same_table_context(accepted):
    # Controlled existing revenue repair proves transport and own-final guards,
    # not recognition/correction of GU's direct/indirect semantic error.
    pages = tuple({**p, 'text': p['text'] + (CONTEXT if p['page'] == 3 else '')}
                  for p in PAGES)
    paper, packet, repaired, review, final = material(pages=pages)
    final['checks'][0]['accepted'] = accepted
    provider = Provider([review, {'repaired_facts': [repaired]}, final])
    original = paper.model_dump_json()
    source = packet.model_dump_json()
    result, _ = review_workpaper(paper, packet=packet, provider=provider,
        work_id='6gv-table-context', identity=workpaper_processing_identity(real=False, review=True))
    assert [c['purpose'] for c in provider.calls] == [
        'review_profile_workpaper', 'repair_profile_workpaper', 'verify_profile_workpaper_repair']
    for call in provider.calls:
        assert call['payload']['source_text'] == packet.model_text()
        assert CONTEXT in call['payload']['source_text']
    assert paper.model_dump_json() == original
    assert packet.model_dump_json() == source
    assert result.elements.business_structure == paper.elements.business_structure
    names = [f.metrics[0].name for f in result.elements.scale_and_mix.facts]
    assert ('营业收入' in names) == accepted


@pytest.mark.parametrize('remap,notes', [(False, False), (True, False), (True, True)])
def test_v10_changes_only_existing_transcription_versions_and_frame(tmp_path, remap, notes):
    pages = ({'page': 207, 'text': '三、权益情况\n' + CONTEXT},)
    index = index_sections(pages)
    selection = SectionSelection(selected_section_ids=(index[0].section_id,),
        rationale='源阅读局限检查', stop_reason='不恢复或猜测列关系')
    options = dict(remap_layout=remap, preserve_note_markers=notes)
    old = build_section_packet(_report(), pages, index, selection, **options)
    legacy_bytes = old.model_dump_json()
    legacy_text_hash = hashlib.sha256(old.model_text().encode()).hexdigest()
    new = build_section_packet(_report(), pages, index, selection,
        table_column_uncertainty=True, **options)
    expected = json.loads(legacy_bytes)
    expected['transcription_version'] += TABLE_COLUMN_UNCERTAINTY_TRANSCRIPTION_SUFFIX
    expected['reading_scope']['transcription_version'] += TABLE_COLUMN_UNCERTAINTY_TRANSCRIPTION_SUFFIX
    assert new.model_dump(mode='json') == expected
    assert new.evidence == old.evidence
    assert new.model_text().splitlines()[1] == TABLE_COLUMN_UNCERTAINTY_FRAME
    assert old.model_text().splitlines()[1].startswith('正常页以等宽文本保留表格布局')
    assert new.model_text().splitlines()[2:] == old.model_text().splitlines()[2:]
    assert CONTEXT in new.model_text()
    for instruction in ('不保证', '所绑原文', 'unclear', '不自动改值或关系', '不否定无关'):
        assert instruction in TABLE_COLUMN_UNCERTAINTY_FRAME
    target = tmp_path / 'packet.json'
    target.write_text(new.model_dump_json())
    loaded = SectionPacket.model_validate_json(target.read_text())
    assert loaded.model_text() == new.model_text()
    # The saved-review owner reconstructs a packet from reading_scope/evidence,
    # using the default top-level transcription version. It must keep v10 too.
    rebuilt = SectionPacket(report=loaded.report, reading_scope=loaded.reading_scope,
                            evidence=loaded.evidence)
    assert rebuilt.model_text() == new.model_text()
    assert old.model_dump_json() == legacy_bytes
    assert hashlib.sha256(old.model_text().encode()).hexdigest() == legacy_text_hash
    assert SectionPacket.model_validate_json(legacy_bytes).model_dump_json() == legacy_bytes


@pytest.mark.parametrize('guide', [V9, V10])
@pytest.mark.parametrize('accepted', [True, False])
def test_explicit_guide_and_disk_reload_reach_real_four_stage_wires(tmp_path, guide, accepted):
    from research.company_profile.workpaper import BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
    from tests.unit.test_research.test_company_profile_independent_core_policy import v3_material
    from tests.unit.test_research.test_company_profile_review_failures import gateway
    from tests.unit.test_utils.test_llm_gateway import _response

    pages, _, replies = v3_material()
    pages = tuple({**p, 'text': p['text'] + (CONTEXT if p['page'] == 3 else '')}
                  for p in pages)
    replies[3] = {'repaired_facts': replies[3]['narrative_facts']}
    replies[4]['checks'][0]['accepted'] = accepted
    provider, _, transport, client, _ = gateway([_response(r) for r in replies])
    identity = workpaper_processing_identity(real=False, review=True,
        subject_scope_limits=True, business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY)
    identity.update(section_guide_version=guide, preprocessing_version=NESTED_NUMBERING_PREPROCESSING_VERSION,
                    quality_review_profile='review', repair_profile='test')
    try:
        author = run_workpaper(report=_report(), pages=pages, processing_identity=identity,
            provider=provider, work_id='6gv-frame-wire')
        packet_path, paper_path = tmp_path / 'packet.json', tmp_path / 'paper.json'
        packet_path.write_text(author.packet.model_dump_json())
        paper_path.write_text(author.workpaper.model_dump_json())
        packet = SectionPacket.model_validate_json(packet_path.read_text())
        paper = CompanyProfileWorkpaper.model_validate_json(paper_path.read_text())
        result, _ = review_workpaper(paper, packet=packet, provider=provider,
            work_id='6gv-frame-wire', identity=identity)
        bodies = [json.loads(c['payload']['messages'][-1]['content']) for c in transport.calls]
        assert len(bodies) == 5  # selection + extraction/review/repair/own-final
        assert bodies[0]['section_guide_version'] == guide
        from research.company_profile.workpaper_llm import CORE_SOURCE_PAIRING_SECTION_GUIDE
        assert bodies[0]['reading_questions'] == list(CORE_SOURCE_PAIRING_SECTION_GUIDE)
        for body in bodies[1:]:
            assert body['source_text'] == packet.model_text()
            assert CONTEXT in body['source_text']
            assert (TABLE_COLUMN_UNCERTAINTY_FRAME in body['source_text']) == (guide == V10)
        assert paper.generation.section_guide_version == guide
        assert packet.evidence == author.packet.evidence
        assert paper_path.read_text() == author.workpaper.model_dump_json()
        assert packet_path.read_text() == author.packet.model_dump_json()
        assert result.elements.business_structure == paper.elements.business_structure
        assert any(f.fact_id == 'review-add:missing-role' for f in result.elements.revenue_model.facts) == accepted
    finally:
        client.close()
