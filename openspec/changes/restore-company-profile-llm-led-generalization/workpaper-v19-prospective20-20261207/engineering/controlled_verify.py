"""One old-fixture ordinary v11/v19 run; real owners, substituted supplier wire."""
from __future__ import annotations

import asyncio
import ast
from dataclasses import replace
import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import sys
import tempfile
import types
from unittest.mock import patch

REPO = Path('/home/python/Quote')
HERE = Path(__file__).resolve().parent
NETWORK = []


def offline(event, args):
    if event in {'socket.getaddrinfo', 'socket.connect', 'socket.connect_ex', 'socket.sendto'}:
        NETWORK.append(event)
        raise PermissionError('6.GZ engineering: no network')


def bootstrap():
    """Reuse GY's package-startup isolation; all business modules stay real."""
    sys.path.insert(0, str(REPO))
    for name in ('research', 'research.company_profile', 'research.providers', 'utils'):
        module = types.ModuleType(name)
        module.__path__ = [str(REPO.joinpath(*name.split('.')))]
        sys.modules[name] = module
    from utils import logging_manager
    for name in dir(logging_manager):
        if name.endswith('_logger') or name in ('logger', 'LogContext', 'log_execution', 'log_performance'):
            setattr(sys.modules['utils'], name, getattr(logging_manager, name))


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()


def run(root, *, case='original'):
    from research.company_profile import operations, task_entry
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper import (
        ELEMENT_LABELS, SOURCE_FOLLOW_UP_FLAG, WORKPAPER_FOCUSED_REVIEW_POLICY,
        WORKPAPER_STAGE_REVIEW_POLICY,
    )
    from research.company_profile.workpaper_llm import (
        FOCUSED_REVIEW_SECTION_GUIDE_VERSION, TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION,
    )
    from research.company_profile.workpaper_review import workpaper_hash
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    from research.storage import ResearchStorageManager
    from tests.unit.test_research.test_business_profile_pdf_artifacts import _pdf_bytes
    from tests.unit.test_utils.test_llm_gateway import _response
    from utils.config_manager import UnifiedConfigManager, ResearchConfig, ResearchStorageConfig
    from utils.llm.testing import ScriptedTransport

    assert case in {'original','v19_supplementary','v19_core','v18_supplementary'}
    focused = case != 'v18_supplementary'
    guide = FOCUSED_REVIEW_SECTION_GUIDE_VERSION if focused else TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION
    policy = WORKPAPER_FOCUSED_REVIEW_POLICY if focused else WORKPAPER_STAGE_REVIEW_POLICY
    supplementary_only = case.endswith('_supplementary')

    # Load only the existing fixture declarations, avoiding unrelated test-module
    # imports of DataManager/Telegram. No application implementation is replaced.
    fixture_namespace = {}
    for filename, names in (
        ('test_company_profile_operations.py', {'_OfficialAssetAccess'}),
        ('test_company_profile_6gr_http_run.py', {'STOCKS', 'SOURCES'}),
    ):
        source = REPO/'tests/unit/test_research'/filename
        nodes = [n for n in ast.parse(source.read_text()).body if
            (isinstance(n, ast.ClassDef) and n.name in names) or
            (isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id in names for t in n.targets))]
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), 'exec'), fixture_namespace)
    code = fixture_namespace['STOCKS'][0]
    main, answer = fixture_namespace['SOURCES'][code]
    pdf = root / 'old-gr-fixture.pdf'
    raw = _pdf_bytes(['1. Business', ' '.join((main, answer))])
    pdf.write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()
    assets = fixture_namespace['_OfficialAssetAccess'](pdf_path=pdf, digest=digest, announcement_id='6gz-old-gr-fixture')
    db = str(root / 'research.db')
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(db_path=db,
        financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(root / 'quotes.db'), attach_quotes_db=False)))
    storage.initialize()
    register_business_profile_shared_annual_report_asset(storage=storage,
        asset=assets.get_effective_asset(code))
    current = UnifiedConfigManager(str(REPO / 'config')).get_llm_config()
    config = replace(current, profiles={n: replace(p, api_key_env='TEST_LLM_KEY')
        for n, p in current.profiles.items()})
    out = root / 'output'
    reader = CompanyProfileReadService(out)
    wire_rows, budgets, pending, follow_observations = [], [], [], []

    def fact(fid, text):
        return dict(fact_id=fid, text=text, subject_scope='consolidated_group', period='2025',
            evidence_ids=['source-0002'], metrics=[])

    def finding(fid, element):
        return dict(finding_id='controlled-' + fid, element=element, severity='material',
            issue_type='other', action='correct', affected_fact_id=fid,
            evidence_ids=['source-0002'], explanation='Offline unchanged candidate branch only.')

    class Wire(ScriptedTransport):
        def __init__(self, budget):
            super().__init__([])
            self.budget = budget
            self.reading = 0

        async def send(self, url, headers, payload, timeout_seconds):
            content = payload['messages'][-1]['content']
            body = json.loads(content.rsplit('\n\n', 1)[-1])
            stage = None
            if 'sections' in body:
                self.reading += 1
                assert self.reading <= 2, 'no recursive acquisition'
                assert body['section_guide_version'] == guide
                stage = 'select'
                reply = dict(selected_section_ids=[max(body['sections'], key=lambda row: row[3])[0]],
                    rationale='Existing GR fixture business source.', deferred=[], stop_reason='Bounded.')
            elif 'repair_targets' in body:
                stage = 'repair'
                reply = dict(repaired_facts=[target['original_fact'] for target in body['repair_targets']])
            elif 'candidates' in body:
                stage = 'final'
                reply = dict(checked_fact_ids=[f['fact_id'] for f in body['candidates']],
                    checks=[dict(fact_id=f['fact_id'], accepted=True, evidence_ids=f['evidence_ids'],
                        explanation='Offline same-source candidate.') for f in body['candidates']])
                if 'source_request_context' in body:
                    reply['source_request_outcomes'] = [dict(request_id=q['request_id'], status='resolved',
                        supporting_fact_ids=['answer'], reason='Existing fixture answer.')
                        for q in body['source_request_context']['requests']]
            elif 'draft' in body:
                macro = len(payload['messages']) == 3 and payload['messages'][1]['role'] == 'user'
                stage = ('macro' if macro else 'shard') if focused else 'review'
                if self.reading == 1 and not pending:
                    parent = reader._latest_by_instrument()[code]
                    assert parent.workpaper.quality_review is None
                    assert parent.workpaper.generation.section_guide_version == guide
                    pending.append((parent.work_id, workpaper_hash(parent.workpaper)))
                if macro or not focused:
                    reply = dict(reviewed_fact_ids=[] if focused else list(body['fact_hashes']), findings=[])
                    if not focused:
                        reply['findings'] = [finding('main' if self.reading==1 else 'answer',
                            'business_structure' if self.reading==1 else 'revenue_model')]
                    reply['source_requests'] = [dict(element='revenue_model',
                        question='How do customers pay for the services?' if self.reading == 1 else 'Any further source detail?',
                        reason='Controlled source question.',
                        priority='supplementary' if supplementary_only and self.reading==1 else 'core')]
                    if case=='v19_core' and self.reading==1:
                        reply['source_requests'] = [dict(element='position', question='Which optional supply-chain detail is given?',
                            reason='Optional fixture suggestion only.',priority='supplementary'),
                            *reply['source_requests'], dict(element='products_services', question='Which services earn customer fees?',
                                reason='Second core question in one merged pass.',priority='core')]
                    if 'source_request_context' in body:
                        reply['source_request_outcomes'] = [dict(request_id=q['request_id'], status='unresolved',
                            supporting_fact_ids=[], reason='Wait for candidate own final.')
                            for q in body['source_request_context']['requests']]
                else:
                    ids = list(body['fact_hashes'])
                    target = 'main' if self.reading == 1 else 'answer'
                    reply = dict(reviewed_fact_ids=ids, findings=[finding(target,
                        'business_structure' if self.reading == 1 else 'revenue_model')])
            else:
                stage = 'extract'
                assert main in body['source_text'] and answer in body['source_text']
                elements = {n: dict(status='unclear', facts=[], narrative_facts=[],
                    limitations=['Not acquired in this bounded reading.']) for n in ELEMENT_LABELS}
                for element, fid, text in (
                    [('business_structure', 'main', main), ('products_services', 'product', main)]
                    if self.reading == 1 else [('revenue_model', 'answer', answer)]):
                    elements[element] = dict(status='observed', facts=[],
                        narrative_facts=[fact(fid, text)], limitations=[])
                reply = dict(schema_version='company_profile_workpaper_draft.v1', elements=elements)
                if self.reading == 1:
                    reply['supply_chain'] = dict(position=dict(status='observed', facts=[fact('position', main)], limitations=[]))
            wire_rows.append(dict(stage=stage, reading=self.reading, model=payload['model'],
                max_output=payload.get('max_tokens', payload.get('max_completion_tokens', payload.get('max_output_tokens'))),
                payload_bytes=len(json.dumps(payload, ensure_ascii=False, separators=(',', ':')).encode()),
                request_sha256=hashlib.sha256(canonical(payload)).hexdigest(),
                physical=self.budget.snapshot()['physical_requests']))
            budgets.append(id(self.budget))
            self.responses.append(_response(reply))
            return await super().send(url, headers, payload, timeout_seconds)

    clients = []
    original_client = task_entry.LlmClient
    def client_factory(cfg, *, physical_budget):
        wire = Wire(physical_budget)
        client = original_client(cfg, physical_budget=physical_budget, transport=wire)
        clients.append(client)
        return client

    plan = dict(schema_version='company_profile_task_plan.v2', run_id='6gz-old-fixture-controlled',
        authorization_status='authorized', approval_reference='OFFLINE FIXTURE ONLY; NO SUPPLIER AUTHORITY',
        action='run', instrument_ids=[code], document_versions={code:digest}, knowledge_cutoff='2026-12-07',
        output_root=str(out), checkpoint_root=str(root/'checkpoints'), subject_scope_limits=True,
        section_guide_version=guide,
        source_gap_follow_up=True, high_output_compact_mode=True, review_owner_binding_policy='unique_existing_fact_id.v1',
        extract=task_entry.logical_route_snapshot(config, 'semantic_extraction', member_timeout_envelope=True),
        review=task_entry.logical_route_snapshot(config, 'workpaper_review', member_timeout_envelope=True),
        budget=dict(seconds=36000, tokens=15_000_000, physical_requests=48, recoveries=8,
            max_per_logical_request=1, logical_seconds=2700, priced_cost_cny='10', billing_mode='development_unpriced'))
    if focused:
        plan.update(workpaper_review_policy=WORKPAPER_FOCUSED_REVIEW_POLICY, focused_review_shard_size=10)
    if case!='original':
        plan['run_id']='6gz-core-only-'+case
        plan['budget'].update(seconds=18000,physical_requests=35)
    path = root / 'offline-only.json'
    path.write_text(json.dumps(plan))
    original_follow = operations.CompanyProfileTaskService._source_gap_follow_up
    async def observed_follow(owner, record, **kwargs):
        original = canonical(record.model_dump(mode='json'))
        before = len(wire_rows)
        ledger = owner.execution_budget
        deadline = kwargs['deadline']
        answer = await original_follow(owner, record, **kwargs)
        assert original==canonical(record.model_dump(mode='json'))
        saved = out/'company_profile_common_core.v1'/(record.work_id+'.json')
        assert original==canonical(json.loads(saved.read_text()))
        assert owner.execution_budget is ledger
        follow_observations.append(dict(result=answer,mock_sends=len(wire_rows)-before,
            persisted_suggestions_unchanged=True, shared_company_budget=True,
            deadline_unchanged=kwargs['deadline']==deadline,
            original_suggestions=[q.model_dump(mode='json') for q in record.workpaper.quality_review.source_requests]))
        return answer

    with patch.dict(os.environ, {'TEST_LLM_KEY':'offline-only'}), \
        patch.object(task_entry, 'load_project_environment', lambda: None), \
        patch.object(task_entry, 'LlmClient', client_factory), \
        patch.object(operations.CompanyProfileTaskService, '_source_gap_follow_up', observed_follow):
        result = asyncio.run(task_entry.execute_configured_task(action='run', storage=storage,
            execution_plan_file=path, shared_asset_access=assets, llm_config=config))
    if result['state'] != 'completed':
        records = list((out/'company_profile_common_core.v1').glob('*.json'))
        errors = [{ 'file':p.name, 'review':json.loads(p.read_text()).get('workpaper',{}).get('quality_review')}
            for p in records]
        summary = dict(state='controlled_fixture_failure', calls=wire_rows, reviews=errors,
            network_attempts=NETWORK, new20_touched=False)
        failure_file='controlled-result.json' if case=='original' else 'core-follow-up-'+case+'.json'
        (HERE/failure_file).write_text(json.dumps(summary, ensure_ascii=False, indent=2)+'\n')
        raise AssertionError(json.dumps(summary, ensure_ascii=False)[:6000])
    assert len(clients) == 1 and len(set(budgets)) == 1
    phases = ['select','extract','shard','macro','repair','final'] if focused else ['select','extract','review','repair','final']
    skipped = case=='v19_supplementary'
    assert [r['stage'] for r in wire_rows] == phases * (1 if skipped else 2)
    assert len(follow_observations)==1
    follow=follow_observations[0]
    if skipped:
        assert follow['result']==dict(state='not_needed',reason='no_core_source_requests')
        assert follow['mock_sends']==0
    else:
        assert follow['result']['state']=='completed'
        assert follow['mock_sends']==len(phases)
        targets=follow['result']['enrichment_plan']['targets']
        assert len(targets)==(2 if case=='v19_core' else 1)
        assert len(targets)<=6
        wanted=[q for q in follow['original_suggestions'] if not focused or q['priority']=='core']
        assert targets==[{k:q[k] for k in ('element','question')} for q in wanted]
        child=reader._latest_by_instrument(work_id=follow['result']['work_id'],include_enrichments=True)[code]
        assert child.execution.input_identity.processing_identity[SOURCE_FOLLOW_UP_FLAG] is False
        assert child.workpaper.quality_review.source_requests  # Further core suggestion is saved, not executed.
    profile = reader.research_profile(code)
    query = reader.query(instrument_ids=(code,))['profiles']
    export = reader.export((code,), export_directory=root/'export')
    annual = next(Path(p) for p in export['files'] if Path(p).name == 'annual_profiles.json')
    assert export['profiles'] == query
    assert json.loads(annual.read_text())['profiles'] == [profile]
    assert CompanyProfileReadService(out).research_profile(code) == profile
    assert any(row['fact'] and row['fact_id'] == ('main' if skipped else 'answer') for row in profile['facts'])
    optional_ids={q['request_id'] for q in follow['original_suggestions'] if q['priority']=='supplementary'}
    if focused and optional_ids:
        optional_gaps=[gap for gap in profile['information_gaps'] if gap.get('source_request_id') in optional_ids]
        assert len(optional_gaps)==len(optional_ids) and all(gap['active'] for gap in optional_gaps)
    parent = reader._latest_by_instrument(work_id=pending[0][0], include_enrichments=True)[code]
    assert parent.workpaper.quality_review is None
    assert workpaper_hash(parent.workpaper) == pending[0][1]
    ledger = json.loads((root/'checkpoints/executions'/plan['run_id']/'budget.json').read_text())
    assert ledger['physical_requests'] == len(wire_rows) == len(phases)*(1 if skipped else 2)
    assert not NETWORK
    result_summary = {key:result[key] for key in ('action','state','execution_plan')}
    result_summary['first_work_ids'] = result['first_read']['enqueue']['work_ids']
    result_summary['review_items'] = result['review_batch']['items']
    ledger_summary = {k:v for k,v in ledger.items() if k not in {'attempts','recoveries','request_states'}}
    return dict(state='passed_controlled_old_fixture_only', real_model_calls=0, network_attempts=NETWORK,
        verified_operations_sha256=hashlib.sha256((REPO/'research/company_profile/operations.py').read_bytes()).hexdigest(),
        case=case, ordinary_run=True, section_guide_version=guide,
        review_policy=policy, shard_size=10 if focused else None, source_gap_follow_up=True,
        one_pending_first_read_persisted=True, parent_unchanged=True, one_enrichment_only=not skipped,
        follow_up_observations=follow_observations, optional_gaps_preserved=bool(optional_ids) and focused,
        nonempty_repair_and_own_final_each_reading=True, one_client_one_budget=True,
        query_export_fresh_equal=True, calls=wire_rows, ledger=ledger_summary,
        execution_result=result_summary, semantic_quality='not_assessed', new20_touched=False,
        harness_history=[dict(kind='startup_import_failure',business_started=False),
            dict(kind='fixture_message_discriminator',trials=2,mock_physical_per_trial=4,
                cause='Three messages can also mean system/system/user shard. Application unchanged.'),
            dict(kind='fixture_read_assertion',ordinary_run_completed=True,mock_physical=12,
                cause='query/export profiles are original single-reading projection; annual_profiles and research_profile are merged research projection. Corrected to the existing GY contract; no owner change.')])


if __name__ == '__main__':
    import argparse
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--case',choices=('original','v19_supplementary','v19_core','v18_supplementary'),default='original')
    args=parser.parse_args()
    sys.addaudithook(offline)
    root = Path(tempfile.mkdtemp(prefix='company-profile-6gz-engineering-'))
    os.environ['QUOTE_DEV_LOG_DIR'] = str(root/'logs')
    try:
        bootstrap()
        previous = json.loads((HERE/'controlled-result.json').read_text()) if (HERE/'controlled-result.json').exists() else {}
        proof = run(root,case=args.case)
        if previous.get('state') == 'controlled_fixture_failure':
            proof['prior_harness_failure'] = dict(real_model_calls=0,network_attempts=previous['network_attempts'],
                physical_mock_calls=len(previous['calls']),
                reason='Fixture classified three-message [system,system,user] shard as [system,user,user] macro; corrected fixture discriminator only. Application unchanged.')
        proof['cleanup'] = dict(path=str(root), bytes=sum(p.stat().st_size for p in root.rglob('*') if p.is_file()))
        # One small evidence file; no request/DB/source copies retained.
        proof['ledger'].pop('attempts', None)
        evidence_file='controlled-result.json' if args.case=='original' else 'core-follow-up-'+args.case+'.json'
        (HERE/evidence_file).write_text(json.dumps(proof, ensure_ascii=False, indent=2)+'\n')
        print(json.dumps({k:proof[k] for k in ('state','real_model_calls','network_attempts','query_export_fresh_equal')}))
    finally:
        logging.shutdown()
        # NFS log handles of the parser's exiting workers can briefly defer
        # unlink. Preserve the exact owned path for explicit post-exit cleanup.
        try:
            shutil.rmtree(root)
        except OSError as exc:
            print(json.dumps(dict(cleanup_pending=str(root), error=str(exc))))
