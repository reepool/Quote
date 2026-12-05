"""Real GU initial bytes, controlled missing stages, ordinary disk plan/TaskService.

No controlled reply here is an original GU repair/final or semantic score.
"""
from copy import deepcopy
from dataclasses import replace
import gzip
import hashlib
import json
from pathlib import Path
import time

from fastapi import FastAPI
import httpx
import pytest

from api.company_profile_routes import router, annual_profile_reader
from research.company_profile import task_entry
from research.company_profile.operations import CompanyProfileTaskService
from research.company_profile.reads import CompanyProfileReadService, _record_processing_identity
from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
from research.company_profile.workpaper import CompanyProfileWorkpaper, WorkpaperQualityReview, workpaper_elements
from research.company_profile.workpaper_review import (
    SAVED_REVIEW_RESUME_POLICY as VERSION, REVIEW_OWNER_BINDING_FLAG as FLAG,
    REVIEW_OWNER_BINDING_POLICY as POLICY, _project, prepare_review_recovery,
    _reconsume_saved_review, workpaper_hash, review_workpaper,
)
from research.company_profile.workpaper_sections import SectionPacket
from tests.unit.test_research.test_company_profile_review_owner_hint import offline, SAVED, FIXTURES  # noqa: F401
from tests.unit.test_research.test_company_profile_review_execution import storage_for
from tests.unit.test_research.test_company_profile_review_failures import gateway
from tests.unit.test_utils.test_llm_gateway import _response


def fact_map(paper):
    return {f.fact_id: f for e in workpaper_elements(paper).values() for f in e.facts}


def saved_material(name, root):
    path = FIXTURES / f'review_owner_hint_{name}_6gu.json.gz'
    data = path.read_bytes()
    assert hashlib.sha256(data).hexdigest() == SAVED[name]
    payload = json.loads(gzip.decompress(data))
    seed = CompanyProfileWorkpaper.model_validate(payload['review_seed'])
    quality = WorkpaperQualityReview.model_validate(payload['expected_quality_review'])
    replacements = {f.affected_fact_id: f.revised_fact.model_dump(mode='json') for f in quality.findings
        if f.resolution == 'corrected_pending_trust' and f.original_fact is not None}
    paper = _project(seed, review=quality, findings=quality.findings, replacements=replacements)
    receipts = []
    for call, response in zip(quality.calls, payload['responses']):
        raw = response['response']['choices'][0]['message']['content']
        assert hashlib.sha256(raw.encode()).hexdigest() == call.response_hash
        receipts.append({**call.model_dump(mode='json'), 'raw_content': raw,
            'response_payload': json.loads(raw)})
    record = CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps({**payload['record_metadata'],
        'workpaper': paper.model_dump(mode='json'), 'workpaper_receipts': receipts}))
    writer = CompanyProfileResearchWriter(root / 'output')
    parent_payload = record.model_dump(mode='json')
    link = parent_payload['execution']['input_identity']['processing_identity'].pop('workpaper_review_recovery')
    parent_payload.update(work_id=link['base_work_id'], workpaper=seed.model_dump(mode='json'), workpaper_receipts=[])
    parent = CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(parent_payload))
    assert workpaper_hash(parent.workpaper) == link['base_workpaper_sha256']
    writer.persist(parent)
    base_path = writer.persist(record)
    saved_input = dict(schema_version=VERSION, original_seed=seed.model_dump(mode='json'),
        original_seed_sha256=workpaper_hash(seed), source_sha256=SAVED[name],
        source_member=str(path.relative_to(Path(__file__).resolve().parents[3])),
        response_sha256s=[r['response_hash'] for r in receipts],
        approval_reference='6.GV offline engineering only; A owns real dispatch')
    identity = _record_processing_identity(record)
    identity = {**identity, FLAG: POLICY, 'execution_mode': 'offline_fake',
        'quality_review_profile': 'review', 'repair_profile': 'test'}
    return seed, record, saved_input, identity, base_path


def source_pages(seed):
    pages = {}
    for evidence in seed.evidence:
        for span in evidence.source_spans:
            text = pages.setdefault(span.page, [])
            text.extend(' ' for _ in range(max(0, span.end - len(text))))
            text[span.start:span.end] = span.quote
    return tuple({'page_number': number, 'text': ''.join(text)} for number, text in sorted(pages.items()))


@pytest.mark.parametrize('name,count,kept', [('jinhua', 1, 0), ('tielong', 6, 24)])
@pytest.mark.asyncio
async def test_disk_plan_fresh_service_nonempty_repair_final_writer_reads_asgi(tmp_path, name, count, kept):
    seed, base, saved_input, identity, base_path = saved_material(name, tmp_path)
    before = base_path.read_bytes()
    reader = CompanyProfileReadService(tmp_path / 'output')
    plan = reader.plan_review_recovery(seed.report.instrument_id, request_id='gv-' + name,
        source_recheck_policy=VERSION, saved_review_input=saved_input)
    plan_path = tmp_path / 'ordinary-review-plan.json'
    plan_path.write_text(json.dumps(plan, ensure_ascii=False))
    # Cross the persistence boundary: discard planner/service objects; parse disk.
    del reader, plan
    plan = json.loads(plan_path.read_text())
    restored_seed, resume, _ = prepare_review_recovery(base, source_recheck_policy=VERSION,
        saved_review_input=saved_input)
    previous = _reconsume_saved_review(restored_seed, resume['receipts'], identity)
    assert sum(f.resolution == 'corrected_pending_trust' for f in previous.quality_review.findings) == kept
    target_ids = ['scp-f1'] if name == 'jinhua' else ['SC-P1','SC-P2','SC-U2','SC-U3','SC-D2','SC-D3']
    candidates = [fact_map(seed)[fid].model_dump(mode='json') for fid in target_ids]
    if name == 'jinhua':
        candidates[0]['evidence_ids'].append('source-0039')
    final = dict(checked_fact_ids=target_ids, checks=[dict(fact_id=f['fact_id'], accepted=True,
        evidence_ids=f['evidence_ids'], explanation='Controlled engineering verdict, not GU original.') for f in candidates])
    provider, _, transport, client, budget = gateway([_response({'repaired_facts': candidates}), _response(final)])
    client.config = replace(client.config, profiles={n: replace(p, timeout_seconds=180, attempt_timeout_seconds=180)
        for n,p in client.config.profiles.items()})
    provider.timeout_seconds = 180
    budget.prices = {k: replace(p, context_tokens=2_000_000) for k,p in budget.prices.items()}
    storage = storage_for(tmp_path)
    from research.business_profile_production_operations import BusinessProfileAnnouncementFrontierRepository
    from tests.unit.test_research.test_business_profile_production_operations import _announcement
    symbol, exchange = seed.report.instrument_id.split('.')
    BusinessProfileAnnouncementFrontierRepository(storage).upsert_record(
        instrument={'instrument_id': seed.report.instrument_id, 'symbol': symbol,
            'exchange': {'SH':'SSE','BJ':'BSE'}[exchange]},
        record=_announcement('gv-' + name, '公司2025年年度报告', published_at='2026-04-01T16:00:00+00:00'))
    service = CompanyProfileTaskService(storage=storage, output_root=tmp_path / 'output',
        checkpoint_root=tmp_path / 'checkpoints', provider=provider, processing_identity=identity,
        execution_budget=budget, token_budget=1_000_000,
        page_source=lambda _: {'report': seed.report, 'pages': source_pages(seed)})
    try:
        result = await service.execute_review_batch([plan], knowledge_cutoff='2026-12-05', max_elapsed_seconds=180)
        assert result['state'] == 'completed', result
        assert len(transport.calls) == 2
        assert [r['purpose'] for r in provider.workpaper_receipts] == ['repair_profile_workpaper','verify_profile_workpaper_repair']
        targets = json.loads(transport.calls[0]['payload']['messages'][-1]['content'])['repair_targets']
        assert {t['target_fact_id'] for t in targets} == set(target_ids)
        assert len(targets) == count
        reader = CompanyProfileReadService(tmp_path / 'output')
        profile = reader.research_profile(seed.report.instrument_id)
        current = reader._latest_by_instrument(work_id=profile['latest_reading_work_id'],
            include_enrichments=True)[seed.report.instrument_id]
        quality = current.workpaper.quality_review
        assert quality.status == 'completed_with_open_findings', quality.error
        assert quality.error is None
        assert quality.checked_fact_hashes
        assert len(quality.findings) == len(base.workpaper.quality_review.findings)
        assert sum(f.resolution == 'corrected_pending_trust' for f in quality.findings) == kept + count
        old_success = {f.finding_id:f for f in previous.quality_review.findings if f.resolution == 'corrected_pending_trust'}
        assert all(f == old_success[f.finding_id] for f in quality.findings if f.finding_id in old_success)
        assert [f for f in quality.findings if f.resolution in {'metrics_limited','subject_scope_limited'}] == [
            f for f in previous.quality_review.findings if f.resolution in {'metrics_limited','subject_scope_limited'}]
        assert set(quality.retained_request_ids) == {r['request_id'] for r in resume['receipts']}
        assert base_path.read_bytes() == before
        projected = reader.research_profile(seed.report.instrument_id)
        exported = reader.export((seed.report.instrument_id,), tmp_path / 'export')
        assert exported['profiles'] == reader.query((seed.report.instrument_id,))['profiles']
        assert json.loads((tmp_path / 'export/annual_profiles.json').read_text())['profiles'] == [projected]
        assert CompanyProfileReadService(tmp_path / 'output').research_profile(seed.report.instrument_id) == projected
        app = FastAPI()
        app.include_router(router, prefix='/api/v1')
        app.dependency_overrides[annual_profile_reader] = lambda: reader
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://offline') as http:
            response = await http.get('/api/v1/research/company/' + seed.report.instrument_id + '/annual-profile')
            assert response.status_code == 200 and response.json() == projected
        assert (await service.execute_review_batch([plan]))['items'][0]['state'] == 'already_processed'
        assert len(transport.calls) == 2
    finally:
        await client.close()


@pytest.mark.parametrize('mutation', ['seed','source','response_hash','raw','duplicate','authority'])
def test_saved_resume_rejects_changed_input_before_any_model(tmp_path, mutation):
    _, record, descriptor, _, _ = saved_material('jinhua', tmp_path)
    if mutation == 'seed':
        descriptor['original_seed']['limitations'].append('Changed seed')
    elif mutation == 'source':
        descriptor['original_seed_sha256'] = '0' * 64
    elif mutation == 'response_hash':
        descriptor['response_sha256s'][0] = '0' * 64
    elif mutation == 'authority':
        descriptor['approval_reference'] = ''
    elif mutation == 'raw':
        rows = deepcopy(record.workpaper_receipts)
        rows[0]['raw_content'] += ' '
        record = record.model_copy(update={'workpaper_receipts': rows})
    else:
        record = record.model_copy(update={'workpaper_receipts': (*record.workpaper_receipts, record.workpaper_receipts[0])})
    with pytest.raises(ValueError):
        prepare_review_recovery(record, source_recheck_policy=VERSION, saved_review_input=descriptor)


@pytest.mark.parametrize('bad_final', ['reject','missing_check','unknown_evidence'])
def test_new_candidate_without_own_valid_final_keeps_all_old_successes(tmp_path, bad_final):
    seed, record, descriptor, identity, _ = saved_material('tielong', tmp_path)
    _, resume, _ = prepare_review_recovery(record, source_recheck_policy=VERSION, saved_review_input=descriptor)
    candidate = fact_map(seed)['SC-P1'].model_dump(mode='json')
    final = {'checked_fact_ids':['SC-P1'], 'checks': [] if bad_final == 'missing_check' else [
        {'fact_id':'SC-P1','accepted':bad_final != 'reject',
         'evidence_ids':['unknown-source'] if bad_final == 'unknown_evidence' else candidate['evidence_ids'],
         'explanation':'Controlled invalid/new verdict, never GU history.'}]}
    provider, _, transport, client, budget = gateway([_response({'repaired_facts':[candidate]}),_response(final)])
    client.config = replace(client.config, profiles={n: replace(p, timeout_seconds=180, attempt_timeout_seconds=180)
        for n,p in client.config.profiles.items()})
    budget.prices = {k: replace(p, context_tokens=2_000_000) for k,p in budget.prices.items()}
    try:
        current, _ = review_workpaper(seed, packet=SectionPacket(report=seed.report,
            reading_scope=seed.reading_scope,evidence=seed.evidence), provider=provider,
            work_id='gv-negative',identity=identity,resume=resume)
        assert len(transport.calls) == 2
        assert sum(f.resolution == 'corrected_pending_trust' for f in current.quality_review.findings) == 24
        assert 'SC-P1' not in fact_map(current)
    finally:
        import asyncio
        asyncio.run(client.close())


@pytest.mark.asyncio
async def test_configured_plan_uses_a_shared_clock_and_never_reopens_old_budget(tmp_path, monkeypatch):
    from tests.unit.test_research.test_company_profile_6gk_dual_pool_plan import dual_config, route_plan

    seed, _, descriptor, _, _ = saved_material('jinhua', tmp_path)
    recovery = CompanyProfileReadService(tmp_path / 'output').plan_review_recovery(seed.report.instrument_id,
        request_id='gv-clock',source_recheck_policy=VERSION,saved_review_input=descriptor)
    config = dual_config()
    plan = route_plan(tmp_path,config)
    plan.update(action='review_batch',instrument_ids=[seed.report.instrument_id],
        document_versions={seed.report.instrument_id:seed.report.document_version},review_plans=[recovery],
        review_owner_binding_policy=POLICY,section_guide_version=seed.generation.section_guide_version)
    plan['budget'].update(seconds=6000,logical_seconds=2700,physical_requests=8,recoveries=6,max_per_logical_request=3)
    plan_path = tmp_path / 'clock-plan.json'
    plan_path.write_text(json.dumps(plan))
    calls = []
    async def capture(**kwargs):
        assert kwargs['action'] == 'review_batch' and kwargs['review_plans'] == (recovery,)
        assert kwargs['processing_identity'][FLAG] == POLICY
        assert 0 < kwargs['execution_budget'].remaining_time() <= 60
        calls.append(kwargs)
        return {'state':'controlled-configured-handoff','new_model_requests':0}
    monkeypatch.setattr(task_entry,'execute_published_task',capture)
    started = time.time() - 104340
    result = await task_entry.execute_configured_task(action='review_batch',storage=None,
        execution_plan_file=plan_path,llm_config=config,shared_started_wall=started)
    assert result['state'] == 'controlled-configured-handoff' and len(calls) == 1
    assert await task_entry.execute_configured_task(action='review_batch',storage=None,
        execution_plan_file=plan_path,llm_config=config,shared_started_wall=started) == result
    with pytest.raises(ValueError,match='different task parameters'):
        await task_entry.execute_configured_task(action='review_batch',storage=None,
            execution_plan_file=plan_path,llm_config=config,shared_started_wall=started-1)
    with pytest.raises(TimeoutError,match='shared.*deadline'):
        await task_entry.execute_configured_task(action='review_batch',storage=None,
            execution_plan_file=plan_path,llm_config=config,shared_started_wall=time.time()-104401)
    assert len(calls) == 1
