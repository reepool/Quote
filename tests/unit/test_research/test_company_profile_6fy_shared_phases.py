"""6.FY adapter only: real TaskService phases, scripted HTTP, shared budget."""
import asyncio
from dataclasses import replace
import hashlib
import importlib.util
import json
from pathlib import Path
import time

import pytest

from tests.unit.test_research.test_business_profile_pdf_artifacts import _pdf_bytes
from tests.unit.test_research.test_company_profile_operations import _OfficialAssetAccess
from tests.unit.test_research.test_company_profile_review_execution import storage_for
from tests.unit.test_utils.test_llm_gateway import _config, _response
from tests.unit.test_utils.test_llm_physical_budget import _budget, _client
from utils.llm.testing import ScriptedTransport

ROOT = Path(__file__).resolve().parents[3]
PATH = ROOT / 'openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-prospective20-closeout-20261128/prospective20_operator.py'
SPEC = importlib.util.spec_from_file_location('six_fy_operator_test', PATH)
OP = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(OP)


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError('6.FY controlled transport must not call network')
    monkeypatch.setattr('socket.getaddrinfo', fail)
    monkeypatch.setattr('socket.create_connection', fail)


def test_first_read_nonempty_then_review_share_budget_client_and_absolute_deadline(tmp_path, monkeypatch):
    from research.company_profile.workpaper import ELEMENT_LABELS
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from utils import llm

    monkeypatch.setattr(OP, 'EXTRACT', 'test')
    monkeypatch.setattr(OP, 'REVIEW', 'review')
    monkeypatch.setattr(OP, 'OUTPUT', tmp_path / 'raw20')
    monkeypatch.setenv('TEST_LLM_KEY', 'controlled-only')
    pdf = tmp_path / 'annual.pdf'
    pdf.write_bytes(_pdf_bytes(['1. Business\nCompany provides equipment services. '
        'Equipment services are the main products. Company earns service fees.']))
    document = hashlib.sha256(pdf.read_bytes()).hexdigest()
    row = dict(instrument_id='600000.SH', document_version=document)
    access = _OfficialAssetAccess(pdf_path=pdf, digest=document, announcement_id='recovery-report')
    config = _config(max_retries=1, max_schema_repair_attempts=0, requests_per_minute=0)
    config = replace(config, profiles={**config.profiles, 'review': replace(config.profiles['test'], name='review', reasoning_effort='high')})
    budget = _budget(deadline=time.monotonic()+240, max_tokens=1000000, max_requests=10,
        ledger_path=tmp_path/'budget.json', run_authorization='company_profile_workpaper_development.2026-11-11')
    deadline = budget.deadline
    sequence = []
    class Transport(ScriptedTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            body = json.loads(payload['messages'][-1]['content'])
            assert client.physical_budget is budget and budget.deadline == deadline
            if 'sections' in body:
                sequence.append('select')
                section = max(body['sections'], key=lambda r:r[3])[0]
                reply = dict(selected_section_ids=[section], rationale='Read company business.', deferred=[], stop_reason='Selected source.')
            elif 'draft' not in body:
                sequence.append('extract')
                elements={name:dict(status='unclear',facts=[],limitations=['Not obtained.']) for name in ELEMENT_LABELS}
                for name, fid, text in [('business_structure','main','Company provides equipment services.'),
                    ('products_services','products','Equipment services are the main products.'),
                    ('revenue_model','revenue','Company earns service fees.')]:
                    elements[name]=dict(status='observed',facts=[dict(fact_id=fid,text=text,subject_scope='consolidated_group',
                        period='2025',evidence_ids=['source-0001'],metrics=[])],limitations=[])
                reply=dict(schema_version='company_profile_workpaper_draft.v1',elements=elements)
            else:
                sequence.append('review')
                assert len(transport.calls)==2 and budget.snapshot()['physical_requests']==3
                assert 'limit_subject_scope' in json.dumps(payload['response_format'])
                assert {f['fact_id'] for e in body['draft']['elements'].values() for f in e['facts']}=={'main','products','revenue'}
                reply=dict(reviewed_fact_ids=['main','products','revenue'],findings=[])
            response=_response(reply,usage=dict(prompt_tokens=90,completion_tokens=10,total_tokens=100))
            self.responses.append(response)
            return await super().send(url,headers,payload,timeout_seconds)
    transport=Transport([]);clients=[]
    def factory(config,*,physical_budget):
        assert physical_budget is budget
        value=_client(transport,physical_budget,config);clients.append(value);return value
    monkeypatch.setattr(llm,'LlmClient',factory)
    client = None
    # The transport observes the very client allocated by the adapter factory.
    def observed_factory(config,*,physical_budget):
        nonlocal client
        client=factory(config,physical_budget=physical_budget);return client
    monkeypatch.setattr(llm,'LlmClient',observed_factory)
    result=asyncio.run(OP.shared_phases(row=row,storage=storage_for(tmp_path),config=config,access=access,
        checkpoint=tmp_path/'checkpoints',evidence=tmp_path/'evidence',budget=budget,
        approval='offline-controlled-shared-budget-only',admit_send=lambda:None))
    assert result['state']=='completed' and result['review_status']=='completed'
    assert result['budget_shared_exact_instance'] and result['unchanged_budget_deadline']
    assert len(clients)==1 and sequence==['select','extract','review']
    assert budget.deadline==deadline and budget.snapshot()['physical_requests']==3
    assert budget.snapshot()['charged_tokens']==300
    first=json.loads((tmp_path/'evidence/first-api.json').read_text())
    final=json.loads((tmp_path/'evidence/automatic-final-api.json').read_text())
    assert sum(bool(f['fact']) for f in first['facts'])==3
    assert first['readings'][0]['review_status']=='not_reviewed'
    assert sum(bool(f['fact']) for f in final['facts'])==3
    assert CompanyProfileReadService(tmp_path/'raw20').research_profile('600000.SH')==final
    work=final['latest_reading_work_id'];record=CompanyProfileRuntimeRecordV3.model_validate_json(
        (tmp_path/'raw20/company_profile_common_core.v1'/f'{work}.json').read_text())
    identity=record.execution.input_identity.processing_identity
    assert identity['prompt_version'].endswith('.v22')
    assert identity['workpaper_review_policy']=='company_profile_workpaper_review.v16'
    assert identity['workpaper_subject_scope_limit_policy']=='source_review_exact_subject_limits.v1'


def test_partial_company_failure_does_not_stop_group_but_two_same_root_without_draft_stop_dispatch(tmp_path):
    state=OP.GroupState(dict(runtime_stop_file=str(tmp_path/'stop.json')),time.monotonic()+100)
    partial=dict(state='failed',first_readable=True,execution_root_key='gateway:empty')
    state.complete(partial);state.complete(partial)
    assert state.check() is None and state.base.stop_sends is False
    no_draft=dict(state='failed',first_readable=False,execution_root_key='gateway:empty')
    state.complete(no_draft);assert state.check() is None
    state.complete(no_draft)
    assert state.check().startswith('two_consecutive_same_core_execution_failure:')
    assert state.base.stop_sends is False  # Existing in-flight companies retain original limits.


def test_missing_or_partial_reference_consumes_no_attempt(tmp_path,monkeypatch):
    monkeypatch.setattr(OP,'HERE',tmp_path)
    row=dict(instrument_id='600000.SH',document_version='a'*64)
    assert OP.ready_reference(row) is None
    (tmp_path/'a-reference-600000.SH.json').write_text('{')
    assert OP.ready_reference(row) is None
    assert not (tmp_path/'started.json').exists()
