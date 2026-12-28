"""HI cold ID allocation regression: saved macro + controlled repair/final only."""
from __future__ import annotations

import asyncio
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path

import pytest

from research.company_profile import task_entry
from research.company_profile.reads import CompanyProfileReadService, _record_processing_identity
from research.company_profile.workpaper import workpaper_elements, workpaper_fact_hash
from research.company_profile.workpaper_llm import workpaper_processing_identity
from research.company_profile.workpaper_review import (
    REVIEW_OWNER_BINDING_FLAG as FLAG, REVIEW_OWNER_BINDING_POLICY as V1,
    REVIEW_LOCAL_ADDITIONS_POLICY as V2, SAVED_WIRE_FOLLOWUP_POLICY,
    review_workpaper,
)
from research.company_profile.workpaper_sections import SectionPacket
from tests.unit.test_research.test_company_profile_v19_focused_review import _build_provider
from tests.unit.test_research.test_company_profile_6gk_dual_pool_plan import dual_config, route_plan
from tests.unit.test_research.test_company_profile_6hg_saved_selection import body
from utils.llm.testing import ScriptedTransport
from utils.llm.transport import TransportResponse

CHANGE = Path(__file__).resolve().parents[3]/'openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization'
EVIDENCE = CHANGE/'workpaper-semantic-policy-four-validation-20261208/engineering/b1/cold-addition-id'
HG = CHANGE/'workpaper-original-eleven-research-delivery-20261208'


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('HI cold tests forbid supplier/network calls')
    monkeypatch.setattr('socket.getaddrinfo', denied)
    monkeypatch.setattr('socket.create_connection', denied)
    monkeypatch.setattr('socket.socket.connect', denied)


@pytest.fixture(scope='module')
def original():
    fixture = json.loads((EVIDENCE/'original-macro.json').read_text())
    assert hashlib.sha256(fixture['raw_content'].encode()).hexdigest() == fixture['response_sha256']
    record = CompanyProfileReadService(HG/'delivery')._latest_by_instrument(
        work_id='bp-work-fb197e09f2141451ebe8e550', include_enrichments=True)['603197.SH']
    seed = record.workpaper.model_copy(update={'quality_review':None,'use_review':None})
    facts = {f.fact_id:f for e in workpaper_elements(seed).values() for f in e.facts}
    assert len(facts)==42
    assert '仓储' in facts['review-add:M:macro-01'].text
    assert 'DILL' in facts['review-add:M:macro-02'].text
    return fixture, record, seed, facts


def proof(name, value):
    if file := os.environ.get('QUOTE_HI_COLD_ID_PROOF'):
        path=Path(file)
        path.parent.mkdir(parents=True,exist_ok=True)
        data=json.loads(path.read_text()) if path.exists() else {}
        data[name]=value
        path.write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')


def replay(original, *, policy=V2, fault=None):
    fixture, record, seed, old = original
    captured, allocated = [], {}

    class Wire(ScriptedTransport):
        async def send(self,url,headers,payload,timeout_seconds):
            data=body(payload)
            # Stable-prefix requests split source and stage content into two
            # user messages. The final JSON object carries the stage payload.
            for message in payload['messages']:
                if message['role']=='user' and FLAG not in message['content']:
                    at=message['content'].rfind('\n\n')
                    if at>=0:
                        try:
                            data.update(json.loads(message['content'][at+2:]))
                        except ValueError:
                            pass
            captured.append(deepcopy(data))
            if 'repair_targets' in data:
                candidates=[]
                for target in data['repair_targets']:
                    fid=target['finding']['finding_id']
                    allocated[fid]=target['target_fact_id']
                    assert target['original_fact'] is None
                    assert target['target_fact_id'] not in old
                    candidate=dict(fact_id=target['target_fact_id'],
                        text='公司采用直发和仓储销售模式。' if fid.endswith('macro-01') else
                             '公司的TPMS发射器销往整车配套市场和售后服务市场。',
                        subject_scope='unclear', uncertainty_reason='Controlled test only; not a new semantic verdict.',
                        period='2025年', evidence_ids=target['finding']['evidence_ids'],metrics=[])
                    if fault=='source':
                        candidate['text']='营业收入999999999999999999999999999元。'
                    if fault=='out_of_scope':
                        candidate['fact_id']='review-add:M:macro-01'
                    candidates.append(candidate)
                response={'repaired_facts':candidates}
            elif 'candidates' in data:
                assert {f['finding_id'] for f in data['initial_findings']}==set(allocated)
                response=dict(checked_fact_ids=[f['fact_id'] for f in data['candidates']],checks=[
                    dict(fact_id=f['fact_id'],accepted=True,evidence_ids=f['evidence_ids'],
                        explanation='Controlled own-final binding only; no model quality claim.')
                    for f in data['candidates']])
            elif 'lightweight macro source check' in '\n'.join(m['content'] for m in payload['messages']):
                response=json.loads(fixture['raw_content'])  # Unchanged actual 006 response.
            else:
                response=dict(reviewed_fact_ids=[f['fact_id'] for e in data['draft']['elements'].values()
                    for f in e['facts']],findings=[])
            return TransportResponse(status_code=200,data={'model':payload['model'],'choices':[
                {'message':{'content':json.dumps(response,ensure_ascii=False)},'finish_reason':'stop'}],
                'usage':{'prompt_tokens':1,'completion_tokens':1,'total_tokens':2}})

    wire=Wire([])
    provider, client, _=_build_provider(dual_config(),wire)
    provider.offline_only=True
    identity={**_record_processing_identity(record), 'execution_mode':'offline_fake',
        'repair_profile':'semantic_extraction','quality_review_profile':'workpaper_review'}
    identity.pop('workpaper_review_recovery',None)
    if policy is None:
        identity.pop(FLAG,None)
    else:
        identity[FLAG]=policy
    packet=SectionPacket(report=seed.report,reading_scope=seed.reading_scope,evidence=seed.evidence)
    try:
        result,_=review_workpaper(seed,packet=packet,provider=provider,
            work_id='controlled-HI-local-additions',identity=identity)
    finally:
        asyncio.run(client.close())
    assert {fid:f.model_dump(mode='json') for fid,f in old.items()} == {
        f.fact_id:f.model_dump(mode='json') for e in workpaper_elements(result).values() for f in e.facts if f.fact_id in old}
    assert record.workpaper.quality_review is not None and record.workpaper.use_review is not None
    return result,captured,allocated


def test_v2_real_macro_collision_gets_deterministic_local_ids_and_own_final(original):
    result,calls,ids=replay(original)
    assert result.quality_review.status=='completed'
    assert len(ids)==2 and len(set(ids.values()))==2
    assert all(':local-' in fid for fid in ids.values())
    facts={f.fact_id:f for e in workpaper_elements(result).values() for f in e.facts}
    assert len(facts)==44 and set(ids.values()) <= facts.keys()
    assert all(f.resolution=='corrected_pending_trust' for f in result.quality_review.findings)
    assert len([c for c in calls if 'repair_targets' in c])==len([c for c in calls if 'candidates' in c])==1
    # Same exact seed derives the same namespace independent of side effects.
    again,_,same=replay(original)
    assert ids==same and again.elements==result.elements
    proof('v2',dict(allocated=ids,old_fact_count=42,new_controlled_fact_count=44,
        old_facts_unchanged=True,actual_macro_response_sha256=original[0]['response_sha256'],
        existing_id_hashes={fid:workpaper_fact_hash(original[3][fid]) for fid in original[0]['old_target_ids']},
        controlled_own_final=True,supplier_calls=0,new_model_responses=0,deterministic=True))


@pytest.mark.parametrize('policy',[None,V1])
def test_legacy_collision_still_rejects_without_repair_or_overwrite(original,policy):
    result,calls,allocated=replay(original,policy=policy)
    assert result.quality_review.status=='incomplete' and not allocated
    assert result.quality_review.error.count('omission repair target collides')==2
    assert not any('repair_targets' in c or 'candidates' in c for c in calls)
    proof('legacy:'+str(policy),dict(collision_rejections=2,status='incomplete',old_facts_unchanged=True))


@pytest.mark.parametrize('fault',['source','out_of_scope'])
def test_v2_bad_candidates_cannot_reach_final_or_promote(original,fault):
    result,calls,ids=replay(original,fault=fault)
    facts={f.fact_id:f for e in workpaper_elements(result).values() for f in e.facts}
    assert len(facts)==42 and not set(ids.values()) & facts.keys()
    assert not any('candidates' in c for c in calls)
    assert result.quality_review.status in {'incomplete','completed_with_open_findings'}
    proof('rejected:'+fault,dict(controlled_additions_accepted=0,old_facts_unchanged=True,own_final_calls=0))


def test_v2_explicit_plan_identity_and_saved_wire_stays_v1(original,tmp_path):
    raw=route_plan(tmp_path,dual_config())
    raw['review_owner_binding_policy']=V2
    parsed=task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(raw))
    assert parsed.model_dump(mode='json')['review_owner_binding_policy']==V2
    from research.company_profile.workpaper import BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
    identity=workpaper_processing_identity(real=False,review=True,subject_scope_limits=True,
        business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY,review_owner_binding_policy=V2)
    assert identity[FLAG]==V2
    seed=original[2]
    with pytest.raises(ValueError,match='original v1'):
        review_workpaper(seed,packet=SectionPacket(report=seed.report,reading_scope=seed.reading_scope,evidence=seed.evidence),
            provider=None,work_id='not-executed',identity=identity,resume={'mode':SAVED_WIRE_FOLLOWUP_POLICY})
