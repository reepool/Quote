"""6.GH postrun offline fixes. Saved content proves consumption, not new semantics."""
import asyncio
from copy import deepcopy
import hashlib
import json
from pathlib import Path

import pytest

from research.company_profile.workpaper import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY as V3, WORKPAPER_STAGE_PROMPT_VERSION as V24,
    WORKPAPER_COMPACT_PROMPT_VERSION as V23, WORKPAPER_CONTEXT_REVIEW_POLICY,
    WORKPAPER_STAGE_REVIEW_POLICY, CompanyProfileWorkpaper, WorkpaperFact, WorkpaperMetric,
    WorkpaperDraftResponse, _check_fact_source, bind_workpaper_draft,
    normalize_workpaper_draft, workpaper_validation_context, workpaper_repair_wire_schema,
    WorkpaperUseReview, workpaper_fact_hash, workpaper_elements, render_workpaper,
)
from research.company_profile.workpaper_llm import run_workpaper, workpaper_processing_identity
from research.company_profile.workpaper_review import review_workpaper
from research.company_profile.workpaper_delivery import bind_workpaper_use_review, project_workpaper_delivery
from research.company_profile.workpaper_sections import SectionPacket
from tests.unit.test_research.test_company_profile_independent_core_policy import v3_material
from tests.unit.test_research.test_company_profile_review_failures import gateway
from tests.unit.test_research.test_company_profile_workpaper import _report
from tests.unit.test_research.test_company_profile_workpaper_review import Provider
from tests.unit.test_utils.test_llm_gateway import _response

ROOT = Path(__file__).resolve().parents[3]
GH = ROOT / 'openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130'


def _protected_path(path):
    value = ROOT / path
    if value.exists():
        return value
    marker = 'openspec/changes/restore-company-profile-llm-led-generalization/'
    text = str(path)
    if marker in text:
        return ROOT / 'openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization' / text.split(marker, 1)[1]
    return value


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('No real network/model calls in postrun fixes')
    monkeypatch.setattr('socket.getaddrinfo', denied)
    monkeypatch.setattr('socket.create_connection', denied)


@pytest.fixture(scope='module', autouse=True)
def protected():
    seal = json.loads((GH / 'b-original-run-seal.json').read_text())['manifest']
    baseline = json.loads((GH / 'b-protection-baseline.json').read_text())['research']
    for values in (seal, baseline):
        assert all(hashlib.sha256(_protected_path(p).read_bytes()).hexdigest() == h for p, h in values.items())
    yield
    for values in (seal, baseline):
        assert all(hashlib.sha256(_protected_path(p).read_bytes()).hexdigest() == h for p, h in values.items())


def identity():
    value = workpaper_processing_identity(real=False, review=True, subject_scope_limits=True,
        business_role_review_policy=V3)
    value.update(quality_review_profile='review', repair_profile='test')
    return value


def saved(stock, n):
    data = json.loads((GH / 'execution' / stock / 'run/wires' / f'{n:03d}.json').read_text())
    return json.loads(data['response']['choices'][0]['message']['content'])


def saved_paper(stock):
    profile = json.loads((GH / 'execution' / stock / 'run/first-api.json').read_text())
    return CompanyProfileWorkpaper.model_validate(json.loads((GH / 'raw4/company_profile_common_core.v1' /
        (profile['latest_reading_work_id'] + '.json')).read_text())['workpaper'])


def all_facts(value):
    if isinstance(value, dict):
        if 'fact_id' in value and 'metrics' in value:
            yield value
        for v in value.values():
            yield from all_facts(v)
    elif isinstance(value, list):
        for v in value:
            yield from all_facts(v)


def test_new_wire_is_single_group_and_stage_instructions_do_not_author_new_narratives():
    pages, packet, replies = v3_material()
    replies[3] = {'repaired_facts': replies[3]['narrative_facts']}
    provider, _, transport, client, _ = gateway([_response(r) for r in replies])
    try:
        current = identity()
        result = run_workpaper(report=_report(), pages=pages, processing_identity=current,
            provider=provider, work_id='stage-bound-controlled')
        reviewed, _ = review_workpaper(result.workpaper, packet=packet, provider=provider,
            work_id='stage-bound-controlled', identity=current)
        assert reviewed.quality_review.status == 'completed'
        assert reviewed.elements.revenue_model.facts[0].fact_id == 'review-add:missing-role'
        assert reviewed.quality_review.policy_version == WORKPAPER_STAGE_REVIEW_POLICY
        assert len(transport.calls) == 5
        for call in transport.calls[2:]:
            instruction = '\n'.join(m['content'] for m in call['payload']['messages'][:-1])
            assert 'In EACH required element' not in instruction
            assert 'Independently AUTHOR' not in instruction
            assert 'narrative_facts alongside facts' not in instruction
        repair_instruction = transport.calls[3]['payload']['messages'][0]['content']
        assert 'narrative_facts' not in repair_instruction
        assert 'Use each target_fact_id exactly once in repaired_facts' in repair_instruction
        assert 'WorkpaperFact' in repair_instruction
        assert current['prompt_version'] == V24
        assert 'narrative_facts' in workpaper_repair_wire_schema(business_role_policy=V3)['required']
        new_schema = workpaper_repair_wire_schema(business_role_policy=V3, prompt_version=V24)
        assert new_schema['required'] == ['repaired_facts']
        assert set(new_schema['properties']) == {'repaired_facts'}
    finally:
        asyncio.run(client.close())


def test_original_taskservice_saved_plan_new_instance_on_v24(tmp_path, monkeypatch):
    # Reuse the established two-stage acceptance procedure with new explicit
    # identity and a controlled single-array reply, not another business loop.
    from tests.unit.test_research import test_company_profile_constraint_simplification as original
    original_material = original.v3_material
    def single_lane_material():
        pages, packet, replies = original_material()
        replies[3] = {'repaired_facts': replies[3]['narrative_facts']}
        return pages, packet, replies
    monkeypatch.setattr(original, 'identity', identity)
    monkeypatch.setattr(original, 'v3_material', single_lane_material)
    monkeypatch.setattr(original, 'WORKPAPER_COMPACT_PROMPT_VERSION', V24)
    monkeypatch.setattr(original, 'WORKPAPER_CONTEXT_REVIEW_POLICY', WORKPAPER_STAGE_REVIEW_POLICY)
    original.test_original_task_first_read_saved_plan_fresh_service_review_batch(tmp_path)


@pytest.mark.parametrize('new', [True, False])
def test_heading_request_keeps_readable_financial_child_when_parent_is_oversized(new):
    from research.company_profile.workpaper_llm import SECTION_GUIDE_VERSION
    pages = [dict(page=1, text='第十节 财务报告\n' + '财务原文' * 45000 +
        '\n一、会计政策\n(一) 收入\n1、收入确认原则\n(1) 具体收入确认\n按合同电费逐月确认收入。\n2、其他政策\n其他。')]
    calls = []
    class Capture:
        offline_only = True
        def workpaper_request(self, **kwargs):
            calls.append(kwargs)
            raise ValueError('controlled stop after navigation request')
    current = identity()
    if not new:
        current.update(prompt_version=V23, section_guide_version=SECTION_GUIDE_VERSION,
            workpaper_review_policy=WORKPAPER_CONTEXT_REVIEW_POLICY)
    with pytest.raises(ValueError, match='controlled stop'):
        run_workpaper(report=_report(), pages=pages, processing_identity=current,
            provider=Capture(), work_id='heading-capture')
    request = calls[0]
    assert request['purpose'] == 'select_profile_sections'
    assert any(r[2] == '第十节 财务报告' and r[3] > 160000 for r in request['payload']['sections'])
    child = [r for r in request['payload']['sections'] if r[2] == '(1) 具体收入确认']
    assert bool(child) is new
    if new:
        assert 0 < child[0][3] < 160000 and child[0][1] is not None
        assert 'An oversized financial-report parent does not exclude its selectable short children' in request['instructions']
        assert any('分部业务定义' in row['sources'] for row in request['payload']['reading_questions'])


@pytest.mark.parametrize('fault', ['unknown', 'duplicate', 'no_final', 'bad_final', 'extra_lane'])
def test_new_repair_target_and_own_final_guards_stay_strict(fault):
    _, packet, replies = v3_material()
    raw = normalize_workpaper_draft(replies[1], business_role_policy=V3, prompt_version=V24)
    paper = bind_workpaper_draft(WorkpaperDraftResponse.model_validate(raw), report=packet.report,
        reading_scope=packet.reading_scope, evidence=packet.evidence, origin='controlled_fixture')
    candidate = deepcopy(replies[3]['narrative_facts'][0])
    repair = {'repaired_facts': [candidate]}
    final = deepcopy(replies[4])
    if fault == 'unknown': candidate['fact_id'] = 'unsolicited'
    if fault == 'duplicate': repair['repaired_facts'].append(deepcopy(candidate))
    if fault == 'no_final': final = ValueError('controlled final unavailable')
    if fault == 'bad_final': final['checks'][0]['accepted'] = False
    if fault == 'extra_lane': repair['narrative_facts'] = []
    reviewed, _ = review_workpaper(paper, packet=packet, provider=Provider([replies[2], repair, final]),
        work_id='stage-bound-negative', identity=identity())
    assert not reviewed.elements.revenue_model.facts
    assert reviewed.elements.business_structure.facts == paper.elements.business_structure.facts


def test_actual_guohai_unauthorized_six_ids_are_not_silently_dropped():
    paper = saved_paper('000750.SZ')
    packet = SectionPacket(report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence)
    initial, repair = saved('000750.SZ', 3), saved('000750.SZ', 4)
    before = deepcopy(repair)
    reviewed, _ = review_workpaper(paper, packet=packet, provider=Provider([initial, repair]),
        work_id='saved-guohai-new-wire-rejection', identity=identity())
    assert reviewed.quality_review.status == 'incomplete'
    assert 'narrative_facts' in reviewed.quality_review.error  # new contract rejects the extra lane
    assert repair == before
    assert not any(f.resolution == 'corrected_pending_trust' for f in reviewed.quality_review.findings)


def test_saved_eps_glyphs_preserved_and_old_identity_still_rejects():
    raw = next(f for f in all_facts(saved('601688.SH', 2)) if f['fact_id'] == 'SM-F05')
    before = deepcopy(raw)
    with pytest.raises(ValueError, match='source_unit cannot relabel'):
        WorkpaperFact.model_validate(raw)
    fact = WorkpaperFact.model_validate(raw, context=workpaper_validation_context(V24))
    assert raw == before
    assert all(fact.model_dump(mode='json')[k] == v for k, v in raw.items() if k != 'metrics')
    assert all(all(new.get(k) == v for k, v in old.items()) for old, new in
        zip(raw['metrics'], fact.model_dump(mode='json')['metrics']))
    paper = saved_paper('601688.SH')
    sources = {e.evidence_id: e for e in paper.evidence}
    _check_fact_source(fact, sources, check_units=True, source_spelling=True)
    data = paper.model_dump(mode='json')
    data['generation']['prompt_version'] = V24
    data['elements']['scale_and_mix']['facts'].append(before)
    restored = CompanyProfileWorkpaper.model_validate_json(json.dumps(data, ensure_ascii=False))
    assert next(f for f in restored.elements.scale_and_mix.facts if f.fact_id == 'SM-F05') == fact
    assert '元/股' in render_workpaper(restored, delivery=project_workpaper_delivery(restored))
    data['generation']['prompt_version'] = V23
    with pytest.raises(ValueError, match='source_unit cannot relabel'):
        CompanyProfileWorkpaper.model_validate(data)


@pytest.mark.parametrize('fault', ['wrong_unit', 'wrong_scale', 'currency', 'number', 'sign'])
def test_equivalent_glyph_policy_does_not_allow_bad_numbers_units_or_currency(fault):
    metric = deepcopy(next(f for f in all_facts(saved('601688.SH', 2)) if f['fact_id'] == 'SM-F05')['metrics'][0])
    if fault == 'wrong_unit': metric['source_unit'] = '元／吨'
    if fault == 'wrong_scale': metric['source_unit'] = '万元／股'
    if fault == 'currency': metric.update(unit='人民币元', source_unit='人民币元', currency='USD')
    if fault == 'number': metric['value'] = '17.3'
    if fault == 'sign': metric['value'] = '-1.73'
    with pytest.raises(ValueError):
        WorkpaperMetric.model_validate(metric, context=workpaper_validation_context(V24))


@pytest.mark.parametrize('phase', ['first', 'repair'])
def test_actual_tunnel_decline_spelling_passes_only_new_source_policy(phase):
    if phase == 'first':
        raw = next(f for f in all_facts(saved('600820.SH', 2)) if f['fact_id'] == 'F-SM-01')
    else:
        raw = next(f for f in saved('600820.SH', 4)['repaired_facts'] if f['fact_id'] == 'review-add:REV-OMIT-SCALE')
    fact = WorkpaperFact.model_validate(raw)
    sources = {e.evidence_id: e for e in saved_paper('600820.SH').evidence}
    with pytest.raises(ValueError, match='净利润同比变动'):
        _check_fact_source(fact, sources, check_units=True)
    _check_fact_source(fact, sources, check_units=True, source_spelling=True)
    assert all(fact.model_dump(mode='json')[k] == v for k, v in raw.items() if k != 'metrics')
    assert all(all(new.get(k) == v for k, v in old.items()) for old, new in
        zip(raw['metrics'], fact.model_dump(mode='json')['metrics']))


@pytest.mark.parametrize('bad', ['amount', 'sign', 'percent_points', 'period'])
def test_decline_policy_does_not_borrow_amount_or_change_period_or_direction(bad):
    from research.company_profile.workpaper import WorkpaperEvidence, WorkpaperSpan
    raw = dict(fact_id='negative', text='净利润比上年同期减少22.07%。', subject_scope='consolidated_group',
        period='2025年度', evidence_ids=['source-1'], metrics=[dict(name='净利润同比', raw_value='-22.07',
            value='-22.07', unit='%', source_unit='%', currency=None, subject_scope='consolidated_group', period='2025年度')])
    if bad == 'amount': raw['metrics'][0].update(unit='元', source_unit='元')
    if bad == 'sign': raw['metrics'][0].update(value='22.07')
    if bad == 'percent_points': raw['metrics'][0].update(unit='百分点', source_unit='百分点')
    if bad == 'period': raw['metrics'][0]['period'] = ''  # existing typed required-period guard
    text = '净利润，比上年同期减少22.07%。'
    source = WorkpaperEvidence(evidence_id='source-1', document_version='v', section_path=('经营',), physical_pages=(1,),
        source_spans=(WorkpaperSpan(page=1, start=0, end=len(text), quote=text),))
    with pytest.raises(ValueError):
        fact = WorkpaperFact.model_validate(raw)
        _check_fact_source(fact, {'source-1': source}, check_units=True, source_spelling=True)


def test_explicit_independent_limitation_is_api_gap_without_fact_rewriting():
    paper = saved_paper('601688.SH')
    fact = next(f for f in paper.elements.revenue_model.facts)
    limitation = '未获取成功：主要赚钱角色仍缺少说明，建议按需补读。'
    review = WorkpaperUseReview(report=paper.report, reviewer='controlled explicit A decision',
        reference='fixture', reference_sha256='a' * 64, decisions=(dict(fact_id=fact.fact_id,
            fact_sha256=workpaper_fact_hash(fact), disposition='source_checked', evidence_ids=fact.evidence_ids,
            reason='controlled source check', limitation=limitation),))
    bound = bind_workpaper_use_review(paper, review)
    delivered = project_workpaper_delivery(bound)
    gap = [g for g in delivered['information_gaps'] if g.get('fact_id') == fact.fact_id and g.get('review_basis') == 'independent_source_check']
    assert len(gap) == 1 and gap[0]['reasons'] == [limitation]
    assert gap[0]['element'] == 'revenue_model'
    suggestion = next(g for g in delivered['suggested_acquisitions'] if g.get('fact_id') == fact.fact_id)
    assert suggestion['reason'] == limitation and suggestion['evidence_ids'] == list(fact.evidence_ids)
    assert next(f for f in delivered['facts'] if f['fact_id'] == fact.fact_id)['fact'] == fact.model_dump(mode='json')
    assert bound.elements == paper.elements
    bad = review.model_dump(mode='json'); bad['decisions'][0]['evidence_ids'] = ['unknown']
    with pytest.raises(ValueError):
        bind_workpaper_use_review(paper, bad)
