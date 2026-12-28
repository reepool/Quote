"""6.GG: unchanged real responses and controlled negatives, never new model scores."""
import asyncio
from copy import deepcopy
from dataclasses import replace
import hashlib
import json
from pathlib import Path

import pytest

from research.company_profile.workpaper import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY as V3,
    CompanyProfileWorkpaper, WorkpaperDraftResponse, bind_workpaper_draft,
    workpaper_elements, workpaper_fact_hash, WORKPAPER_COMPACT_PROMPT_VERSION,
    WORKPAPER_COMPACT_CORE_INSTRUCTIONS, WORKPAPER_CONTEXT_REVIEW_POLICY,
)
from research.company_profile.workpaper_delivery import project_workpaper_delivery
from research.company_profile.workpaper_llm import (
    run_workpaper, workpaper_processing_identity, WORKPAPER_PROMPT_VERSION,
)
from research.company_profile.workpaper_review import review_workpaper, SUBJECT_REVIEW_POLICY, current_review_draft
from research.company_profile.workpaper_sections import SectionPacket
from tests.unit.test_research.test_company_profile_independent_core_policy import v3_material
from tests.unit.test_research.test_company_profile_review_failures import gateway
from tests.unit.test_research.test_company_profile_workpaper import _report
from tests.unit.test_utils.test_llm_gateway import _response

ROOT = Path(__file__).resolve().parents[3]
GF = ROOT / 'openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-independent-core-prospective20-plan-20261130'


@pytest.fixture(scope='module', autouse=True)
def protected_originals():
    roots = (GF, ROOT / 'data/research/company_profile_research_v1_20261123')
    def snapshot():
        return {str(p): hashlib.sha256(p.read_bytes()).hexdigest()
            for root in roots for p in root.rglob('*') if p.is_file() and p.suffix != '.pyc'}
    before = snapshot()
    yield
    assert snapshot() == before


@pytest.fixture(autouse=True)
def offline_only(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('6.GG forbids network and real model calls')
    monkeypatch.setattr('socket.getaddrinfo', denied)
    monkeypatch.setattr('socket.create_connection', denied)


def identity(*, old=False):
    value = workpaper_processing_identity(real=False, review=True, subject_scope_limits=True,
        business_role_review_policy=V3)
    value.update(quality_review_profile='review', repair_profile='test')
    # Keep the reviewed 6.GG v23 contract explicit when current defaults advance.
    from research.company_profile.workpaper_llm import SECTION_GUIDE_VERSION
    value.update(prompt_version=WORKPAPER_COMPACT_PROMPT_VERSION,
        workpaper_review_policy=WORKPAPER_CONTEXT_REVIEW_POLICY, section_guide_version=SECTION_GUIDE_VERSION,
        source_binding_policy='company_workpaper_source_literals.column-wrapped-amounts.v8')
    if old:
        value.update(prompt_version=WORKPAPER_PROMPT_VERSION, workpaper_review_policy=SUBJECT_REVIEW_POLICY)
    return value


def saved(stock):
    wires = [json.loads(p.read_text()) for p in sorted((GF / 'execution' / stock / 'run/wires').glob('*.json'))]
    for path in (GF / 'raw20/company_profile_common_core.v1').glob('bp-work-*.json'):
        raw = json.loads(path.read_text())
        candidate = raw.get('workpaper')
        if candidate and candidate['report']['instrument_id'] == stock and candidate['quality_review'] is None:
            paper = CompanyProfileWorkpaper.model_validate(candidate)
            break
    else:
        raise AssertionError('original first-read record missing')
    packet = SectionPacket(report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence,
        transcription_version=paper.reading_scope.transcription_version)
    original_input = json.loads(wires[2]['request']['messages'][-1]['content'])
    assert packet.model_text() == original_input['source_text']
    assert current_review_draft(paper) == original_input['draft']
    replies = [json.loads(w['response']['choices'][0]['message']['content']) for w in wires[2:]]
    return paper, packet, replies, original_input


def replay(paper, packet, replies, *, old=False):
    provider, _, transport, client, budget = gateway([_response(r) for r in deepcopy(replies)])
    # The retained real packet is larger than the small gateway test's synthetic
    # 120k context. This changes only an in-memory, scripted-test price fixture.
    budget.prices = {key: replace(price, context_tokens=1_000_000) for key, price in budget.prices.items()}
    try:
        result, _ = review_workpaper(paper, packet=packet, provider=provider,
            work_id='6gg-offline', identity=identity(old=old))
        # Validate the actual persisted boundary and read projection, not only model_copy.
        result = CompanyProfileWorkpaper.model_validate_json(result.model_dump_json())
        bodies = [json.loads(c['payload']['messages'][-1]['content']) for c in transport.calls]
        return result, project_workpaper_delivery(result), bodies
    finally:
        asyncio.run(client.close())


@pytest.mark.parametrize('stock', ['600977.SH', '000069.SZ'])
def test_original_responses_get_only_new_version_local_consumption(stock):
    paper, packet, replies, model_input = saved(stock)
    original = deepcopy(replies)
    old, old_delivery, _ = replay(paper, packet, replies, old=True)
    assert old.quality_review.status == 'incomplete'
    new, delivery, calls = replay(paper, packet, replies)
    assert new.quality_review.status == 'completed_with_open_findings'
    assert new.quality_review.error is None
    assert set(new.quality_review.checked_fact_ids) == set(replies[0]['reviewed_fact_ids'])
    if stock == '600977.SH':
        issue = next(f for f in replies[0]['findings'] if f['finding_id'] == 'F-PS-F4-SCOPE')
        original_fact = next(f for e in workpaper_elements(paper).values() for f in e.facts if f.fact_id == 'PS-F4')
        assert issue['subject_scope_limit']['fact_sha256'] == workpaper_fact_hash(original_fact) == model_input['fact_hashes']['PS-F4']
        assert issue['element'] == 'products_services'  # not an element-label error
        assert set(issue['evidence_ids']) > set(original_fact.evidence_ids)
        finding = next(f for f in new.quality_review.findings if f.finding_id == issue['finding_id'])
        assert finding.evidence_ids == tuple(issue['evidence_ids'])
        assert finding.resolution == 'subject_scope_limited'
        fact = next(f for f in delivery['facts'] if f['fact_id'] == 'PS-F4')
        assert fact['state'] == 'limited' and fact['fact']['subject_scope'] == 'unclear'
        assert not fact['fact']['metrics']  # separate original metric defect remains limited
        assert finding.original_fact == original_fact
        wrong_policy = new.model_dump(mode='json')
        wrong_policy['quality_review']['policy_version'] = SUBJECT_REVIEW_POLICY
        with pytest.raises(ValueError, match='context evidence requires'):
            CompanyProfileWorkpaper.model_validate(wrong_policy)
    else:
        finding = next(f for f in new.quality_review.findings if f.finding_id == 'FR-LIM-scope-change')
        assert finding.element == 'limitations' and finding.resolution == 'unresolved'
        assert finding.original_fact is None and finding.revised_fact is None
        assert finding.explanation == original[0]['findings'][-1]['explanation']
        assert finding.explanation in new.limitations
        for name, element in workpaper_elements(paper).items():
            assert set(element.limitations) <= set(workpaper_elements(new)[name].limitations)
        assert all('FR-LIM-scope-change' not in t['target_fact_id']
            for call in calls for t in call.get('repair_targets', ()))
    assert replies == original
    assert new.quality_review.policy_version == WORKPAPER_CONTEXT_REVIEW_POLICY
    changed = {'PS-F4'} if stock == '600977.SH' else set()
    assert [f for f in delivery['facts'] if f['fact_id'] not in changed] == [
        f for f in old_delivery['facts'] if f['fact_id'] not in changed]


def controlled():
    _, packet, replies = v3_material()
    packet = packet.model_copy(update={'evidence': (*packet.evidence,
        packet.evidence[0].model_copy(update={'evidence_id': 'source-other'}))})
    # Source-ready independent facts, without fixture's intentionally malformed siblings.
    raw = deepcopy(replies[1])
    raw['elements']['business_structure']['facts'] = []
    from research.company_profile.workpaper import normalize_workpaper_draft
    paper = bind_workpaper_draft(WorkpaperDraftResponse.model_validate(normalize_workpaper_draft(
        raw, business_role_policy=V3)), report=packet.report, reading_scope=packet.reading_scope,
        evidence=packet.evidence, origin='llm_generated')
    fact = paper.elements.scale_and_mix.facts[0]
    issue = dict(finding_id='scope', element='scale_and_mix', severity='minor', issue_type='wrong_subject',
        action='limit_subject_scope', affected_fact_id=fact.fact_id, evidence_ids=list(fact.evidence_ids),
        explanation='CONTROLLED：仅枚举不能表达原文关系，正文期间和引用保持有据。',
        subject_scope_limit=dict(fact_sha256=workpaper_fact_hash(fact), narrative_supported=True,
            period_supported=True, evidence_supported=True))
    return paper, packet, dict(reviewed_fact_ids=['main', fact.fact_id], findings=[issue])


@pytest.mark.parametrize('action', ['subject', 'metric'])
def test_unique_existing_id_binds_element_before_local_action_checks(action):
    paper, packet, reply = controlled()
    issue = reply['findings'][0]
    issue['element'] = 'products_services'
    if action == 'metric':
        support = issue.pop('subject_scope_limit')
        issue.update(action='limit_metrics', metric_limit=dict(fact_sha256=support['fact_sha256'],
            narrative_supported=True, metric_indices=[0]))
    old, _, _ = replay(paper, packet, [reply], old=True)
    assert old.quality_review.status == 'incomplete'
    new, _, _ = replay(paper, packet, [reply])
    assert new.quality_review.status == 'completed_with_open_findings'
    assert new.quality_review.findings[0].element == 'scale_and_mix'
    assert any('要素提示products_services' in note for note in new.standardization_notes)


@pytest.mark.parametrize('failure', ['hash', 'unknown_evidence', 'missing_original_evidence',
    'duplicate_evidence', 'unknown_target', 'unknown_element', 'duplicate_finding', 'wrong_action'])
def test_context_binding_does_not_approve_bad_or_unknown_opinions(failure):
    paper, packet, reply = controlled()
    issue = reply['findings'][0]
    if failure == 'hash': issue['subject_scope_limit']['fact_sha256'] = '0' * 64
    elif failure == 'unknown_evidence': issue['evidence_ids'].append('unknown-source')
    elif failure == 'missing_original_evidence':
        issue['evidence_ids'] = [e.evidence_id for e in packet.evidence if e.evidence_id not in issue['evidence_ids']][:1]
    elif failure == 'duplicate_evidence': issue['evidence_ids'] *= 2
    elif failure == 'unknown_target': issue['affected_fact_id'] = 'unknown-fact'
    elif failure == 'unknown_element': issue['element'] = 'unknown-element'
    elif failure == 'duplicate_finding': reply['findings'].append(deepcopy(issue))
    elif failure == 'wrong_action': issue['action'] = 'correct'
    new, delivery, calls = replay(paper, packet, [reply])
    assert new.quality_review.status == 'incomplete' and new.quality_review.error
    assert len(calls) == 1  # no unauthorized repair or unknown approval
    assert not any(f.resolution == 'subject_scope_limited' for f in new.quality_review.findings)
    assert 'main' in new.quality_review.checked_fact_ids
    assert next(f for f in delivery['facts'] if f['fact_id'] == 'main')['state'] == 'reviewed'
    assert not any(f['fact_id'] == 'revenue' and f['state'] == 'reviewed' for f in delivery['facts'])


@pytest.mark.parametrize('failure', ['material', 'unknown_evidence', 'existing_target', 'incomplete_checked'])
def test_scope_note_conversion_never_washes_other_contract_problems(failure):
    paper, packet, reply = controlled()
    issue = reply['findings'][0]
    issue.pop('subject_scope_limit')
    issue.update(element='limitations', action='possible_omission', affected_fact_id=None,
        issue_type='material_omission')
    if failure == 'material': issue['severity'] = 'material'
    elif failure == 'unknown_evidence': issue['evidence_ids'] = ['unknown-source']
    elif failure == 'existing_target': issue['affected_fact_id'] = 'unknown-fact'
    elif failure == 'incomplete_checked': reply['reviewed_fact_ids'] = ['main']
    new, _, calls = replay(paper, packet, [reply])
    assert new.quality_review.status == 'incomplete'
    assert not any(f.revised_fact for f in new.quality_review.findings)
    assert len(calls) == 1


def instruction_parts(payload):
    systems = [m['content'] for m in payload['messages'] if m['role'] == 'system']
    if 'Schema: ' not in systems[0]:
        return payload['response_format']['json_schema']['schema'], '\n'.join(systems)
    encoded = systems[0].split('Schema: ', 1)[1]
    schema, end = json.JSONDecoder().raw_decode(encoded)
    return schema, '\n'.join(p for p in (encoded[end:].strip(), *systems[1:]) if p)


def test_original_task_first_read_saved_plan_fresh_service_review_batch(tmp_path):
    from research.business_profile_production_operations import BusinessProfileAnnouncementFrontierRepository
    from research.company_profile.operations import CompanyProfileTaskService
    from research.company_profile.reads import CompanyProfileReadService
    from research.storage import ResearchStorageManager
    from tests.unit.test_research.test_business_profile_production_operations import _announcement
    from utils.config_manager import ResearchConfig, ResearchStorageConfig

    pages, _, replies = v3_material()
    provider, _, transport, client, budget = gateway([_response(r) for r in replies])
    db = str(tmp_path / 'research.db')
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(db_path=db,
        financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(tmp_path / 'quotes.db'), attach_quotes_db=False)))
    current = identity()
    root, checkpoints = tmp_path / 'output', tmp_path / 'checkpoints'
    try:
        storage.initialize()
        BusinessProfileAnnouncementFrontierRepository(storage).upsert_record(
            instrument=dict(instrument_id='600000.SH', symbol='600000', exchange='SSE'),
            record=_announcement('6gg-deferred-fixture', '公司2025年年度报告', published_at='2026-04-01T16:00:00+00:00'))
        def service():
            return CompanyProfileTaskService(storage=storage, output_root=root,
                checkpoint_root=checkpoints, page_source=lambda _: dict(report=_report(), pages=pages),
                provider=provider, processing_identity=current, execution_budget=budget, token_budget=1_000_000)
        first = asyncio.run(service().execute('first_read', knowledge_cutoff='2026-11-30',
            instrument_ids=('600000.SH',), max_items=1, max_elapsed_seconds=180))
        assert first['state'] == 'completed', first
        assert len(transport.calls) == 2
        reader = CompanyProfileReadService(root)
        assert reader.research_profile('600000.SH')['readings'][0]['review_status'] == 'not_reviewed'
        plan = reader.plan_review_recovery('600000.SH', request_id='6gg-persisted-v17-review')
        plan_path = tmp_path / 'plan.json'
        plan_path.write_text(json.dumps([plan]), encoding='utf-8')
        old_records = {p: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in reader.namespace_root.glob('bp-work-*.json')}
        fresh_service = service()  # no in-memory runtime state carried from first_read
        reviewed = asyncio.run(fresh_service.execute_review_batch(json.loads(plan_path.read_text()),
            knowledge_cutoff='2026-11-30', max_elapsed_seconds=180))
        assert reviewed['state'] == 'completed', reviewed
        assert reviewed['items'][0]['review_status'] == 'completed'
        assert len(transport.calls) == 5  # 2 first-read + 3 review/repair/final, one shared fake budget
        records = asyncio.run(fresh_service.execute('query', instrument_ids=('600000.SH',)))
        exported = asyncio.run(fresh_service.execute('export', instrument_ids=('600000.SH',),
            output_directory=tmp_path / 'export'))
        after = CompanyProfileReadService(root)
        assert records['profiles'] == exported['profiles'] == after.query(('600000.SH',))['profiles']
        review_work_id = reviewed['items'][0]['work_id']
        paper = CompanyProfileWorkpaper.model_validate(json.loads(
            (after.namespace_root / (review_work_id + '.json')).read_text())['workpaper'])
        assert paper.generation.prompt_version == WORKPAPER_COMPACT_PROMPT_VERSION
        assert paper.quality_review.policy_version == WORKPAPER_CONTEXT_REVIEW_POLICY
        assert paper.elements.revenue_model.facts[0].fact_id == 'review-add:missing-role'
        api = after.research_profile('600000.SH')
        assert any(r['work_id'] == review_work_id and r['review_status'] == 'completed' for r in api['readings'])
        assert any(f['fact_id'] == 'review-add:missing-role' and f['fact'] is not None for f in api['facts'])
        assert all(hashlib.sha256(p.read_bytes()).hexdigest() == h for p, h in old_records.items())
        repeated = asyncio.run(fresh_service.execute_review_batch(json.loads(plan_path.read_text()),
            knowledge_cutoff='2026-11-30', max_elapsed_seconds=180))
        assert repeated['items'][0]['state'] == 'already_processed'
        assert len(transport.calls) == 5
    finally:
        asyncio.run(client.close())


@pytest.mark.parametrize('old', [False, True])
def test_actual_gateway_four_stage_contract_and_legacy_identity(old):
    pages, packet, replies = v3_material()
    provider, _, transport, client, _ = gateway([_response(r) for r in replies])
    try:
        current = identity(old=old)
        result = run_workpaper(report=_report(), pages=pages, processing_identity=current,
            provider=provider, work_id='6gg-captured-wire')
        reviewed, _ = review_workpaper(result.workpaper, packet=packet, provider=provider,
            work_id='6gg-captured-wire', identity=current)
        assert reviewed.elements.revenue_model.facts[0].fact_id == 'review-add:missing-role'
        assert reviewed.quality_review.status == 'completed'
        assert len(transport.calls) == 5
        counts = []
        schema_counts = []
        for call in transport.calls[1:]:
            schema, instruction = instruction_parts(call['payload'])
            from utils.llm.schema import compact_schema_instruction
            schema_counts.append(len(compact_schema_instruction(schema)))
            counts.append(len(instruction))
            if old:
                assert instruction.count('[source_business_roles.v1]') == 1
                assert instruction.count('[source_business_roles.v2.qualitative-core]') == 1
                assert instruction.count('[source_business_roles.v3.independent-narratives]') == 1
            else:
                assert instruction.count(WORKPAPER_COMPACT_CORE_INSTRUCTIONS) == 1
                assert '[source_business_roles.v1]' not in instruction
                assert len(instruction) < 11_000
        assert current['prompt_version'] == (WORKPAPER_PROMPT_VERSION if old else WORKPAPER_COMPACT_PROMPT_VERSION)
        print('6GG_CAPTURE', json.dumps(dict(old=old, prompt_version=current['prompt_version'],
            review_version=current['workpaper_review_policy'], instruction_characters=counts,
            schema_instruction_characters=schema_counts)))
    finally:
        asyncio.run(client.close())
