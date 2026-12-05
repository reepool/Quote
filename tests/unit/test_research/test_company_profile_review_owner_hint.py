"""Opt-in ID ownership consumption; saved replies and controlled wire, zero models.

The GU fixtures are minimal derivatives of real archived inputs, not authority
records. Synthetic repairs/final verdicts below prove engineering paths only;
they are not missing real GU stages or new scores.
"""
import asyncio
from copy import deepcopy
from dataclasses import replace
import gzip
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from pydantic import ValidationError

from research.company_profile import task_entry
from research.company_profile.http_tasks import CompanyProfileHttpTaskPolicy, CompanyProfileHttpTasks
from research.company_profile.reads import CompanyProfileReadService, _record_processing_identity
from research.company_profile.runtime import (
    CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3, _reading_policy,
)
from research.company_profile.workpaper import CompanyProfileWorkpaper, WorkpaperQualityReview, workpaper_elements
from research.company_profile.workpaper_review import (
    REVIEW_OWNER_BINDING_FLAG as FLAG, REVIEW_OWNER_BINDING_POLICY as POLICY,
    review_workpaper,
)
from research.company_profile.workpaper_sections import SectionPacket
from tests.unit.test_research.test_company_profile_6gk_dual_pool_plan import dual_config, route_plan
from tests.unit.test_research.test_company_profile_6gm_processing_policy import (
    material as entry_material,
    storage_template as storage_template,
)
from tests.unit.test_research.test_company_profile_configured_task import plan_for, save
from tests.unit.test_research.test_company_profile_http_tasks import AUTH, URL, terminal, test_app
from tests.unit.test_research.test_company_profile_review_failures import gateway
from tests.unit.test_research.test_company_profile_stage_bound_contract import identity as base_identity
from tests.unit.test_research.test_company_profile_workpaper_review import Provider, material
from tests.unit.test_utils.test_llm_gateway import _response


FIXTURES = Path(__file__).resolve().parents[2] / 'fixtures/company_profile'
SAVED = {
    'jinhua': '14b1ca7e2e7e9e387a81af5e06328b526fa02206193f179bfc777d1dd7948cd9',
    'tielong': '2ca6b3b219b802f9e9c527d4957f1094646f8ee2b708f26e6920da05490d28b7',
}


@pytest.fixture(autouse=True)
async def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('owner-hint tests forbid network and real model calls')
    monkeypatch.setattr('socket.getaddrinfo', denied)
    monkeypatch.setattr('socket.create_connection', denied)
    monkeypatch.setattr('socket.socket.connect', denied)
    monkeypatch.setenv('TEST_LLM_KEY', 'offline-key')
    monkeypatch.setattr(task_entry, 'load_project_environment', lambda: None)
    async def pulse():
        while True:
            await asyncio.sleep(0.01)
    timer = asyncio.create_task(pulse())
    try:
        yield
    finally:
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)


def identity(enabled=True):
    value = base_identity()
    if enabled:
        value[FLAG] = POLICY
    return value


def facts(paper):
    return {f.fact_id: f for e in workpaper_elements(paper).values() for f in e.facts}


@pytest.fixture
def saved_case(request):
    path = FIXTURES / f'review_owner_hint_{request.param}_6gu.json.gz'
    compressed = path.read_bytes()  # A missing permanent fixture must fail, never skip.
    assert hashlib.sha256(compressed).hexdigest() == SAVED[request.param]
    saved = json.loads(gzip.decompress(compressed))
    assert saved['schema_version'] == 'company_profile_review_owner_hint_fixture.v1'
    responses = saved['responses']
    expected = WorkpaperQualityReview.model_validate(saved['expected_quality_review'])
    assert [r['receipt_number'] for r in responses] == ([3] if request.param == 'jinhua' else [3, 4, 5])
    assert [r['raw_content_sha256'] for r in responses] == [c.response_hash for c in expected.calls]
    for response in responses:
        assert hashlib.sha256(response['response']['choices'][0]['message']['content'].encode()).hexdigest() == response['raw_content_sha256']
    wire = {'response': responses[0]['response'],
            'following_responses': [r['response'] for r in responses[1:]]}
    paper = CompanyProfileWorkpaper.model_validate(saved['review_seed'])
    # Keep the frozen typed expectation and original persistence metadata only.
    # The persistence test supplies its actual reviewed paper/receipts and still
    # validates the complete RuntimeRecordV3 through the original writer/reader.
    record = SimpleNamespace(workpaper=SimpleNamespace(quality_review=expected),
        model_dump=lambda **kwargs: deepcopy(saved['record_metadata']))
    current = dict(saved['record_metadata']['execution']['input_identity']['processing_identity'])
    current.update(execution_mode='offline_fake', quality_review_profile='review', repair_profile='test')
    current.pop('workpaper_review_recovery', None)
    packet = SectionPacket(report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence)
    yield paper, packet, wire, current, record
    assert path.read_bytes() == compressed


def replay(case, *, enabled, repair=None, final=None, mutate=None):
    paper, packet, wire, current, _ = case
    current = deepcopy(current)
    if enabled:
        current[FLAG] = POLICY
    response = deepcopy(wire['response'])
    if mutate:
        payload = json.loads(response['choices'][0]['message']['content'])
        mutate(payload)
        response['choices'][0]['message']['content'] = json.dumps(payload)
    # Empty controlled repair leaves all repair targets open. It does not
    # synthesize the absent real repair/final stages in either GU company.
    replies = [response]
    replies.extend(deepcopy(wire['following_responses']) if repair is None and wire['following_responses']
                   else [_response(repair or {'repaired_facts': []})])
    if final is not None:
        replies.append(_response(final))
    provider, _, transport, client, budget = gateway(replies)
    # This saved source packet is much larger than the tiny gateway fixture.
    # Give its controlled transmission a compatible attempt duration; the
    # original GU request/budget are neither reopened nor modified.
    client.config = replace(client.config, profiles={name: replace(profile,
        timeout_seconds=180, attempt_timeout_seconds=180)
        for name, profile in client.config.profiles.items()})
    provider.timeout_seconds = 180
    budget.prices = {key: replace(price, context_tokens=2_000_000)
                     for key, price in budget.prices.items()}
    try:
        result, receipts = review_workpaper(paper, packet=packet, provider=provider,
            work_id='controlled-owner-hint', identity=current)
        return result, receipts, transport.calls, current
    finally:
        asyncio.run(client.close())


@pytest.mark.parametrize('saved_case', ['jinhua', 'tielong'], indirect=True)
def test_original_003_full_review_owner_preserves_other_findings_and_raw_bytes(saved_case):
    paper, _, wire, _, original = saved_case
    old, _, old_calls, _ = replay(saved_case, enabled=False)
    new, receipts, calls, _ = replay(saved_case, enabled=True)
    assert old.quality_review.status == original.workpaper.quality_review.status == 'incomplete', old.quality_review.error
    assert old.quality_review.findings == original.workpaper.quality_review.findings, [
        (a.finding_id, {k: (v, b.model_dump()[k]) for k, v in a.model_dump().items()
                        if v != b.model_dump()[k]})
        for a, b in zip(old.quality_review.findings, original.workpaper.quality_review.findings)
        if a != b]
    assert 'unknown element' in old.quality_review.error
    assert new.quality_review.error is None
    assert new.quality_review.status == 'completed_with_open_findings'
    assert new.quality_review.policy_version == old.quality_review.policy_version
    raw = wire['response']['choices'][0]['message']['content']
    assert receipts[0]['response_hash'] == hashlib.sha256(raw.encode()).hexdigest()
    assert receipts[0]['raw_content'] == raw
    raw_findings = json.loads(raw)['findings']
    owner = {f.fact_id: name for name, e in workpaper_elements(paper).items() for f in e.facts}
    changed = {f['finding_id'] for f in raw_findings if f['affected_fact_id'] in owner
               and f['element'] != owner[f['affected_fact_id']]}
    bound = {f.finding_id: f for f in new.quality_review.findings}
    assert len(bound) == len(raw_findings) == len(old.quality_review.findings)
    for finding in raw_findings:
        if finding['finding_id'] in changed:
            assert bound[finding['finding_id']].element == owner[finding['affected_fact_id']]
            assert bound[finding['finding_id']].explanation == finding['explanation']
    previous = {f.finding_id: f for f in old.quality_review.findings}
    assert all(bound[fid] == finding for fid, finding in previous.items() if fid not in changed)
    repair = json.loads(calls[1]['payload']['messages'][-1]['content'])['repair_targets']
    targets = {t['target_fact_id']: t for t in repair}
    expected = {'scp-f1'} if paper.report.instrument_id == '920015.BJ' else {
        'SC-P1', 'SC-P2', 'SC-U2', 'SC-U3', 'SC-D2', 'SC-D3'}
    assert expected <= targets.keys()
    assert all(targets[fid]['finding']['element'] == owner[fid] for fid in expected)
    assert not expected & facts(new).keys()  # no candidate/own-final, no promotion
    assert all(bound[f['finding_id']].revised_fact is None for f in raw_findings
               if f['affected_fact_id'] in expected)
    assert len(calls) == (3 if wire['following_responses'] else 2)
    if wire['following_responses']:
        assert sum(f.resolution == 'corrected_pending_trust' for f in new.quality_review.findings) == 24
        assert sum(f.resolution == 'repair_rejected' for f in new.quality_review.findings) == 1
    assert any('原回复未改' in note for note in new.standardization_notes)


@pytest.mark.parametrize('saved_case', ['jinhua'], indirect=True)
@pytest.mark.parametrize('verdict', ['accept', 'reject', 'missing_own_citation', 'missing_check', 'unknown_evidence'])
def test_saved_parent_target_candidate_requires_its_own_final_and_persistent_owner(tmp_path, saved_case, verdict):
    paper, _, wire, _, record = saved_case
    candidate = facts(paper)['scp-f1'].model_dump(mode='json')
    candidate['evidence_ids'].append('source-0039')
    check = dict(fact_id='scp-f1', accepted=verdict != 'reject',
        evidence_ids=list(candidate['evidence_ids']), explanation='Controlled engineering verdict only.')
    if verdict == 'missing_own_citation':
        check['evidence_ids'].remove('source-0039')
    if verdict == 'unknown_evidence':
        check['evidence_ids'].append('source-999999')
    final = dict(checked_fact_ids=['scp-f1'], checks=[] if verdict == 'missing_check' else [check])
    result, receipts, calls, current = replay(saved_case, enabled=True,
        repair={'repaired_facts': [candidate]}, final=final)
    assert len(calls) == 3
    own_final = json.loads(calls[-1]['payload']['messages'][-1]['content'])
    assert own_final['candidates'] == [candidate]
    assert own_final['initial_findings'][0]['element'] == 'position'
    assert ('scp-f1' in facts(result)) is (verdict == 'accept')
    if verdict == 'accept':
        assert facts(result)['scp-f1'].model_dump(mode='json') == candidate
    assert len(result.quality_review.findings) == 11
    assert sum(f.resolution == 'metrics_limited' for f in result.quality_review.findings) == 8
    assert sum(f.resolution == 'subject_scope_limited' for f in result.quality_review.findings) == 2
    assert receipts[0]['response_hash'] == hashlib.sha256(
        wire['response']['choices'][0]['message']['content'].encode()).hexdigest()
    # Use the existing writer/read owner, and parse a fresh typed record.
    payload = record.model_dump(mode='json')
    payload.update(work_id='controlled-gu-owner-hint', workpaper=result.model_dump(mode='json'),
        workpaper_receipts=list(receipts))
    payload['execution']['input_identity']['processing_identity'] = current
    saved = CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(payload))
    path = CompanyProfileResearchWriter(tmp_path / 'output').persist(saved)
    loaded = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text())
    assert loaded == saved and _record_processing_identity(loaded)[FLAG] == POLICY
    reader = CompanyProfileReadService(tmp_path / 'output')
    profile = reader.research_profile(paper.report.instrument_id)
    visible = {r['fact_id']: r['fact'] for r in profile['facts'] if r['fact']}
    assert ('scp-f1' in visible) is (verdict == 'accept')
    assert reader.export((paper.report.instrument_id,), tmp_path / 'export')['profiles'] == reader.query(
        (paper.report.instrument_id,))['profiles']
    assert json.loads((tmp_path / 'export/annual_profiles.json').read_text())['profiles'] == [profile]


@pytest.mark.parametrize('hint', ['supply_chain', 'supply_chain.position', 'unregistered/path', 'supply_chian', 'limitations'])
def test_new_mode_uses_id_for_any_hint_legacy_remains_strict(hint):
    paper, packet, fixed, review, final = material()
    review['findings'][0]['element'] = hint
    for enabled in (False, True):
        provider = Provider([review, {'repaired_facts': [fixed]}, final])
        result, _ = review_workpaper(paper, packet=packet, provider=provider,
            work_id='owner-hint', identity=identity(enabled))
        accepted = enabled or hint == 'limitations'  # already a registered legacy hint
        assert ('revenue' in facts(result)) is accepted
        assert result.quality_review.status == ('completed' if accepted else 'incomplete')
        if accepted:
            assert provider.calls[1]['payload']['repair_targets'][0]['finding']['element'] == 'scale_and_mix'


@pytest.mark.parametrize('fault', ['unknown_id', 'missing_id', 'unknown_source', 'missing_coverage',
    'duplicate_coverage', 'duplicate_finding', 'unauthorized_action', 'extra_field', 'unflagged_repair'])
def test_id_policy_cannot_bypass_binding_coverage_or_schema(fault):
    paper, packet, fixed, review, final = material()
    issue = review['findings'][0]
    issue['element'] = 'parent/path'
    if fault == 'unknown_id': issue['affected_fact_id'] = 'unknown'
    if fault == 'missing_id': issue.update(affected_fact_id=None, action='possible_omission')
    if fault == 'unknown_source': issue['evidence_ids'].append('source-99999')
    if fault == 'missing_coverage': review['reviewed_fact_ids'].remove('main')
    if fault == 'duplicate_coverage': review['reviewed_fact_ids'].append('main')
    if fault == 'duplicate_finding': review['findings'].append(deepcopy(issue))
    if fault == 'unauthorized_action': issue['action'] = 'approve_everything'
    if fault == 'extra_field': issue['new_owner'] = 'parent/path'
    if fault == 'unflagged_repair': fixed['fact_id'] = 'main'
    result, _ = review_workpaper(paper, packet=packet,
        provider=Provider([review, {'repaired_facts': [fixed]}, final]),
        work_id='bad-owner-hint', identity=identity())
    assert result.quality_review.status in {'failed', 'incomplete'}
    assert result.quality_review.error
    assert not any(f.resolution == 'corrected_pending_trust' for f in result.quality_review.findings) or fault in {
        'missing_coverage', 'duplicate_coverage'}


def test_new_fact_omission_still_requires_registered_owner_and_duplicate_fact_ids_fail():
    paper, packet, fixed, review, _ = material()
    issue = review['findings'][0]
    issue.update(element='revenue_model', affected_fact_id=None, action='possible_omission')
    fixed['fact_id'] = 'review-add:' + issue['finding_id']
    final = dict(checked_fact_ids=[fixed['fact_id']], checks=[dict(fact_id=fixed['fact_id'],
        accepted=True, evidence_ids=fixed['evidence_ids'], explanation='Controlled valid omission.')])
    result, _ = review_workpaper(paper, packet=packet,
        provider=Provider([review, {'repaired_facts': [fixed]}, final]), work_id='valid-omission', identity=identity())
    assert result.elements.revenue_model.facts[-1].fact_id == fixed['fact_id']
    duplicate = paper.model_dump(mode='json')
    duplicate['elements']['scale_and_mix']['facts'][0]['fact_id'] = 'main'
    with pytest.raises(ValidationError):
        CompanyProfileWorkpaper.model_validate(duplicate)


@pytest.mark.parametrize('saved_case', ['jinhua'], indirect=True)
@pytest.mark.parametrize('fault', ['metric_hash', 'metric_index', 'subject_hash', 'subject_evidence'])
def test_saved_local_limits_keep_exact_hash_position_and_evidence_constraints(saved_case, fault):
    def mutate(reply):
        metric = next(f for f in reply['findings'] if f.get('metric_limit'))
        subject = next(f for f in reply['findings'] if f.get('subject_scope_limit'))
        if fault == 'metric_hash': metric['metric_limit']['fact_sha256'] = '0' * 64
        if fault == 'metric_index': metric['metric_limit']['metric_indices'] = [999]
        if fault == 'subject_hash': subject['subject_scope_limit']['fact_sha256'] = '0' * 64
        if fault == 'subject_evidence': subject['evidence_ids'] = ['source-0001']
    result, _, _, _ = replay(saved_case, enabled=True, mutate=mutate)
    assert result.quality_review.status == 'incomplete'
    assert 'stale' in result.quality_review.error or 'positions' in result.quality_review.error


@pytest.mark.parametrize('mode', ['cli', 'http'])
@pytest.mark.asyncio
async def test_explicit_plan_selection_reaches_provider_and_saved_review_fresh_read(
    tmp_path, monkeypatch, storage_template, mode,
):
    plan, dependencies, wire, identities = entry_material(tmp_path, monkeypatch, None, storage_template)
    plan['review_owner_binding_policy'] = POLICY
    original_send = wire.send
    async def hinted_send(*args, **kwargs):
        response = await original_send(*args, **kwargs)
        if len(wire.calls) == 3:
            reply = json.loads(response.data['choices'][0]['message']['content'])
            reply['findings'][0]['element'] = 'unregistered/parent-hint'
            response.data['choices'][0]['message']['content'] = json.dumps(reply)
        return response
    wire.send = hinted_send
    policy = CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps(dict(
        schema_version='company_profile_http_task_policy.v1', policy_id='offline-owner-hint',
        allowed_actions=['first_read', 'review_batch'], max_submissions=2, template=plan)))
    # Reload the installed HTTP template, rather than feeding an ad-hoc identity.
    policy = CompanyProfileHttpTaskPolicy.model_validate_json(policy.model_dump_json())
    service = CompanyProfileHttpTasks(policy, dependencies=lambda: dependencies)
    reader = CompanyProfileReadService(tmp_path / 'output')
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=test_app(service, monkeypatch)),
            base_url='http://test') as client:
            async def invoke(current, request_id):
                if mode == 'cli':
                    return await task_entry.execute_configured_task(action=current['action'],
                        execution_plan_file=save(tmp_path, current), **dependencies)
                accepted = await client.post(URL, headers=AUTH, json=dict(request_id=request_id,
                    action=current['action'], instrument_ids=current['instrument_ids']))
                assert accepted.status_code == 202, accepted.text
                status = await terminal(client, accepted.json())
                assert status['state'] == 'completed', status
                assert status['processing_policy'][FLAG] == POLICY
                response = (await client.get(accepted.json()['result_url'], headers=AUTH)).json()['result']
                assert response['profiles'][0] == reader.research_profile('600000.SH')
                return status
            await invoke(plan, 'first-owner-hint')
            assert len(wire.calls) == 2
            before = {p: p.read_bytes() for p in (tmp_path / 'output').rglob('bp-work-*.json')}
            review = {**plan, 'action': 'review_batch', 'run_id': 'review-owner-hint',
                'review_plans': [reader.plan_review_recovery('600000.SH', request_id='saved-owner-hint')]}
            result = await invoke(json.loads(json.dumps(review)), 'review-owner-hint')
            selected = result['execution_plan']['processing_policy'] if mode == 'cli' else result['processing_policy']
            assert selected[FLAG] == POLICY
            assert len(wire.calls) == 5 and all(i[FLAG] == POLICY for i in identities)
            fresh = CompanyProfileReadService(tmp_path / 'output')
            projection = fresh.research_profile('600000.SH')
            loaded = fresh._latest_by_instrument(work_id=projection['latest_reading_work_id'],
                include_enrichments=True)['600000.SH']
            assert _record_processing_identity(loaded)[FLAG] == POLICY
            assert loaded.workpaper.quality_review.status == 'completed'
            assert facts(loaded.workpaper)['revenue'].text == 'Revenue 100.00 CNY.'
            assert any('unregistered/parent-hint' in n for n in loaded.workpaper.standardization_notes)
            assert all(p.read_bytes() == content for p, content in before.items())
            assert reader.export(('600000.SH',), tmp_path / 'export')['profiles'] == reader.query(('600000.SH',))['profiles']
            assert json.loads((tmp_path / 'export/annual_profiles.json').read_text())['profiles'] == [projection]
    finally:
        await service.close()


@pytest.mark.parametrize('schema', ['v1', 'v2'])
def test_absent_selection_preserves_old_plan_hash_and_new_identity_is_distinct(schema):
    root = Path('/isolated/6gm')
    raw = plan_for(root) if schema == 'v1' else route_plan(root, dual_config())
    old = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(raw))
    null = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps({**raw, 'review_owner_binding_policy': None}))
    assert old.model_dump_json() == null.model_dump_json()
    expected = {'v1': '031d2e125a0b906ec45709365cf45fafc7c320b0738d3fbf495b2a04db4df480',
        'v2': '3971959e338bd18ee8afa3532a1278c047f262e5652b14d73526cac929863512'}
    assert hashlib.sha256(json.dumps(old.model_dump(mode='json'), sort_keys=True).encode()).hexdigest() == expected[schema]
    assert FLAG not in identity(False)
    assert _reading_policy(identity()) != _reading_policy(identity(False))
    if schema == 'v1':
        with pytest.raises(ValidationError, match='review_owner_binding_policy'):
            task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps({**raw, 'review_owner_binding_policy': POLICY}))
    else:
        selected = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps({**raw, 'review_owner_binding_policy': POLICY}))
        assert selected.model_dump_json() != old.model_dump_json()
    with pytest.raises(ValidationError):
        task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps({**raw, 'review_owner_binding_policy': 'unknown.v99'}))
