"""HI four real inputs -> typed configured owner -> intercepted lowest transport.

No supplier/model response or host start. Only throwaway, socket-denied test
plans carry a CONTROLLED_OFFLINE_ONLY marker; published four stay planned.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
import gzip
import json
import os
from pathlib import Path
import sys
import time
from unittest.mock import patch

from prepare_inputs import HERE, HG, ORDER, QUESTIONS, REPO, GZ, bootstrap, module, offline, put, read, sha


class CaptureOnly(BaseException):
    """Abort the original physical delegate without invoking any external IO."""


def actual_content(payload):
    result = {}
    decoder = json.JSONDecoder()
    for message in payload['messages']:
        if message['role'] != 'user':
            continue
        content = message['content']
        for at, char in enumerate(content):
            if char != '{':
                continue
            try:
                value, _ = decoder.raw_decode(content[at:])
            except ValueError:
                continue
            if isinstance(value, dict) and ('report' in value or 'workpaper_semantic_boundary_policy' in value):
                result.update(value)
    return result


def verify(root):
    from research.company_profile import task_entry
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter
    from research.company_profile.workpaper import workpaper_fact_hash, workpaper_elements
    from research.company_profile.workpaper_review import CURRENT_DRAFT_REVIEW_POLICY, workpaper_hash, seed_material
    from research.company_profile.workpaper_semantic_policy import (
        SEMANTIC_BOUNDARY_FLAG as FLAG, SEMANTIC_BOUNDARY_POLICY as POLICY,
        SEMANTIC_BOUNDARY_INSTRUCTIONS, COMPLEMENTARY_READING_INSTRUCTIONS,
    )
    from utils.llm.client import LlmClient
    from utils.llm.models import LlmConfig
    from utils.llm.orchestration import LlmPoolCoordinatorRegistry, ProviderCoordinatorRegistry
    from utils.llm.rate_limit import ProfileLimiterRegistry
    from utils.llm.transport import TransportResponse

    index = read(HERE/'plans-index.json')
    parents = read(HERE/'parents-index.json')['stocks']
    companies = {r['instrument_id']:r for r in read(HERE/'cohort.json')['companies']}
    assets = read(HERE/'cache-index.json')['assets']
    config = LlmConfig.from_mapping(read(REPO/'config/13_llm.json')['llm'])
    assert sha(REPO/'config/13_llm.json') == index['shared_llm_config']['sha256']
    helper = module('hi_existing_owner_dependencies', GZ/'live_operator.py')
    captures = {}
    preliminary = {}
    originals = {str(path):sha(path) for code in ORDER for path in (Path(parents[code]['seed_output_root'])).rglob('*.json')}
    for row in index['plans']:
        code = row['instrument_id']
        raw = read(HERE/row['path'])
        assert sha(HERE/row['path']) == row['sha256']
        typed = task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(raw))
        assert typed.authorization_status == 'planned' and not typed.approval_reference
        assert not typed.source_gap_follow_up and typed.workpaper_semantic_boundary_policy == POLICY
        # The real proposed file is refused before gateway, marker or budget creation.
        with patch.object(task_entry, 'LlmClient', side_effect=AssertionError('planned must stop before client')):
            try:
                asyncio.run(task_entry.execute_configured_task(action=raw['action'], storage=None,
                    execution_plan_file=HERE/row['path'], llm_config=config))
            except ValueError as exc:
                assert 'explicitly authorized' in str(exc)
            else:
                raise AssertionError('planned file executed')
        base = root/'capture'/code
        source_root = base/'companies'/code/'output'
        writer = CompanyProfileResearchWriter(source_root)
        source_reader = CompanyProfileReadService(Path(parents[code]['seed_output_root']))
        records, _ = source_reader._validated_snapshot()
        for rec in records:
            writer.persist(rec)
        reader = CompanyProfileReadService(source_root)
        before = reader.research_profile(code)
        assert before == source_reader.research_profile(code)
        record = reader._latest_by_instrument(work_id=row['reading_work_id'], include_enrichments=True)[code]
        assert workpaper_hash(record.workpaper) == row['workpaper_sha256']
        raw.update(output_root=str(source_root), checkpoint_root=str(base/'companies'/code/'checkpoints'))
        native = assets[code]
        with gzip.open(native['artifact_path'], 'rt') as stream:
            native_pages = json.load(stream)['pages']
        targets = {}
        if raw['action'] == 'review_batch':
            fixed = read(HG/'a-audits'/('002797-scope-use-limit.json' if code=='002797.SZ' else '603197-industry-use-limit.json'))
            assert fixed['reading_work_id'] == record.work_id
            targets = {f['fact_id']:f for f in fixed['facts']}
            plan = raw['review_plans'][0]
            seed, resume, author_receipts = reader._prepare_review_recovery(record, source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY)
            assert resume is None and seed.quality_review is None and seed.use_review is None
            assert plan == reader.plan_review_recovery(code, request_id=plan['request_id'],
                reading_work_id=record.work_id, source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY)
            rebuilt, packet, _ = seed_material(seed, report=record.report, real=True,
                source_pdf_path=companies[code]['source_pdf'], native_pages=native_pages,
                selection_receipts=author_receipts)
            assert rebuilt.evidence == seed.evidence and rebuilt.reading_scope == seed.reading_scope
            assert not plan['review_follow_up']['retained_stages']
            facts = {f.fact_id:f for el in workpaper_elements(rebuilt).values() for f in el.facts}
            for fid, target in targets.items():
                assert workpaper_fact_hash(facts[fid]) == target['fact_sha256']
            if code == '603197.SH':
                assert all(facts[fid].subject_scope == 'business_segment' for fid in targets)
                assert sum(len(facts[fid].metrics) for fid in targets) == 9
                assert all(m.subject_scope == 'business_segment' for fid in targets for m in facts[fid].metrics)
            preliminary[code] = dict(fresh_current_draft=True, resume=None, retained_review_stages=0,
                bound_work_id=record.work_id, source_packet_sha256=__import__('hashlib').sha256(packet.model_text().encode()).hexdigest(),
                original_target_hashes={fid:workpaper_fact_hash(facts[fid]) for fid in targets},
                current_authored_fact_count=len(facts), composed_visible_profile_count=parents[code]['current_fact_count'],
                old_use_review_local_only=record.workpaper.use_review is not None,
                old_quality_review_local_only=record.workpaper.quality_review is not None)
        else:
            assert raw['enrichment_plan']['targets'] == [dict(element='revenue_model', question=QUESTIONS[code])]
            preliminary[code] = dict(bound_work_id=record.work_id,
                same_report_active_readings=[{key:r[key] for key in ('work_id','workpaper_sha256','reading_scope')}
                    for r in before['readings'] if not r.get('superseded_by_review_work_id')])
        # Deliberately isolated test authority, never retained as human authority.
        # Both class and socket auditing make this incapable of supplier IO.
        raw.update(authorization_status='authorized', approval_reference='CONTROLLED_OFFLINE_ONLY_NOT_HUMAN_AUTHORITY')
        test_plan = base/'controlled-offline-plan.json'
        put(test_plan, raw)
        observed, seen = [], set()
        provider_inputs = []
        target_facts = {}

        class Transport:
            async def send(self, url, headers, payload, timeout_seconds):
                data = actual_content(payload)
                messages = '\n'.join(m['content'] for m in payload['messages'])
                assert data[FLAG] == POLICY and SEMANTIC_BOUNDARY_INSTRUCTIONS in messages
                # No old review or independent decision enters any request body.
                def banned(value):
                    if isinstance(value, dict):
                        assert not set(value) & {'quality_review','use_review','prior_quality_review','prior_use_review','findings','review_response','repair_response','checks'}
                        for item in value.values(): banned(item)
                    elif isinstance(value, list):
                        for item in value: banned(item)
                banned(data)
                if raw['action']=='enrich':
                    assert 'sections' in data and 'source_text' not in data and 'draft' not in data
                    assert data['targeted_reading']['targets'] == raw['enrichment_plan']['targets']
                    assert data['targeted_reading']['prior_reading_scopes'] == preliminary[code]['same_report_active_readings']
                    assert COMPLEMENTARY_READING_INSTRUCTIONS in messages
                    raise_after = True
                else:
                    assert 'source_text' in data and 'draft' in data and 'sections' not in data
                    draft = data['draft']
                    candidates = [f for el in [*draft['elements'].values(),
                        *(draft.get('supply_chain') or {}).values(),
                        *([draft['company_features']] if draft.get('company_features') else [])]
                        for f in el['facts']]
                    for fact in candidates:
                        if fact['fact_id'] in targets:
                            assert workpaper_fact_hash(type(next(iter(facts.values()))).model_validate(fact)) == targets[fact['fact_id']]['fact_sha256']
                            target_facts[fact['fact_id']] = fact
                    seen.update(f['fact_id'] for f in candidates)
                    raise_after = set(targets) <= seen
                import hashlib
                observed.append(dict(payload_sha256=hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True).encode()).hexdigest(),
                    model=payload['model'], timeout_seconds=timeout_seconds, body=data,
                    schema_boundary_present='never external industry-wide totals' in messages,
                    response_generated=False if raise_after else 'controlled_noop_only'))
                if raise_after:
                    raise CaptureOnly
                return TransportResponse(status_code=200, data={'model':payload['model'],
                    'choices':[{'message':{'content':json.dumps({'reviewed_fact_ids':[f['fact_id'] for f in candidates], 'findings':[]})}, 'finish_reason':'stop'}],
                    'usage':{'prompt_tokens':1,'completion_tokens':1,'total_tokens':2}})

            async def close(self):
                pass

        wire = Transport()
        def client_factory(configuration, *, physical_budget):
            return LlmClient(configuration, transport=wire, owns_transport=True, physical_budget=physical_budget,
                environment={p.api_key_env:'CONTROLLED_OFFLINE_KEY' for p in configuration.profiles.values()},
                limiter_registry=ProfileLimiterRegistry(), provider_coordinator_registry=ProviderCoordinatorRegistry(),
                pool_coordinator_registry=LlmPoolCoordinatorRegistry(), random_source=lambda:0)
        original_request = task_entry._PlanProvider.workpaper_request
        def request(provider, **kwargs):
            assert kwargs['report'] == record.report
            provider_inputs.append(dict(purpose=kwargs['purpose'], instructions=kwargs['instructions'], payload=deepcopy(kwargs['payload'])))
            return original_request(provider, **kwargs)
        deps = helper.dependencies(dict(root=str(base),native={code:native}), companies[code], initialize=True)
        with patch.object(task_entry,'LlmClient',client_factory), patch.object(task_entry,'load_project_environment',lambda:None), \
            patch.object(task_entry._PlanProvider,'workpaper_request',request), \
            patch.dict(os.environ,{p.api_key_env:'CONTROLLED_OFFLINE_KEY' for p in config.profiles.values()}):
            try:
                asyncio.run(task_entry.execute_configured_task(action=raw['action'], execution_plan_file=test_plan,
                    llm_config=config, **deps))
            except CaptureOnly:
                pass
            else:
                raise AssertionError('did not reach intended lowest transport: '+code)
        purposes = {r['purpose'] for r in provider_inputs}
        assert purposes == ({'review_profile_workpaper'} if targets else {'select_profile_sections'})
        assert not any(p.startswith('extract') or p.startswith('repair') or p.startswith('verify') for p in purposes)
        assert not (base/'approval.json').exists() and not (base/'group-start.json').exists()
        assert reader.research_profile(code) == before
        budget = read(Path(raw['checkpoint_root'])/'executions'/raw['run_id']/'budget.json')
        captures[code] = dict(planned_rejected_before_gateway=True, planned_file_unchanged=sha(HERE/row['path'])==row['sha256'],
            report=row['report'], work_id=record.work_id, workpaper_sha256=row['workpaper_sha256'],
            observed_purposes=sorted(purposes), lowest_transport_captures=len(observed),
            controlled_noop_responses=max(0,len(observed)-1), new_supplier_http=0, new_model_responses=0,
            actual_target_facts=target_facts, prior=preliminary[code],
            wires=[{k:v for k,v in item.items() if k!='body'} for item in observed],
            source_gap_auto_follow_up=False, capture_reservations=budget['charged_tokens'],
            reservation_note='Throwaway test reservation, not real usage or paid authority',
            original_parent_profile_unchanged=True,
            provider_max_output_tokens=60000 if targets else 2500,
            instruction_sha256s=[__import__('hashlib').sha256(r['instructions'].encode()).hexdigest() for r in provider_inputs])
        # Only the exact relevant request inputs are kept, no repeated full source.
        if targets:
            from research.company_profile.workpaper_sections import SectionPacket
            for data in (r['body'] for r in observed):
                eids = {f['fact_id']:f['evidence_ids'] for f in target_facts.values()}
                assert eids
                evidence=tuple(e for e in record.workpaper.evidence if '[['+e.evidence_id+']]' in data['source_text'])
                expected=SectionPacket(report=record.report,reading_scope=record.workpaper.reading_scope,
                    evidence=evidence,transcription_version=record.workpaper.reading_scope.transcription_version).model_text()
                assert data['source_text']==expected
            captures[code]['original_source_slices_equal']=True
        else:
            captures[code]['actual_targeted_reading']=observed[0]['body']['targeted_reading']
            captures[code]['heading_count']=len(observed[0]['body']['sections'])
    assert all(sha(path)==digest for path,digest in originals.items())
    result=dict(state='four_typed_inputs_and_original_transport_captures_passed', stocks=captures,
        proposed_authorized_plans=0,human_authority_created=False,host_starts=0,network_calls=0,supplier_http=0,
        model_responses=0,main_writes=0,old_HG_results_unchanged=True,HH_lifecycle_retests=0)
    put(HERE/'verification.json',result)
    return dict(state=result['state'], stocks=len(captures), supplier_http=0, model_responses=0, host_starts=0)


if __name__=='__main__':
    root=Path(sys.argv[1]).resolve(strict=True)
    assert root.parent==REPO/'data/QuoteBak' and root.name.startswith('company-profile-6hi-b1-')
    assert all(os.environ.get(k)==str(REPO/'data/QuoteBak') for k in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR'))
    sys.addaudithook(offline)
    bootstrap(root)
    started=time.monotonic()
    print(json.dumps(verify(root),ensure_ascii=False))
    print('elapsed_seconds',round(time.monotonic()-started,3))
