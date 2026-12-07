"""Real configured entry, saved originals, substituted missing replies only.

CLI: controlled_verify.py [--run-root QuoteBak/company-profile-6hb-b1-<name>]
    [--result-file QuoteBak/company-profile-6hb-b1-<evidence>/verification.json]
The explicit run root must not exist. All private DB/export/log files are removed
on exit. stdout B1_ARTIFACTS is the finite proof; controlled content never enters
the preparation constructor or future real plans.
"""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import replace
import json
import logging
import math
import os
from pathlib import Path
import shutil
import sys
import tempfile
from unittest.mock import patch

from prepare_saved_followup import (
    BAK, CODES, HERE, NETWORK_ATTEMPTS, REPO, bootstrap, canonical, check_environment,
    dependencies_for_one, load_originals, offline, private_root, protection_snapshot,
    saved_wire_descriptor, sha, wire_body,
)


async def verify_one(root, code, bundle, *, accept_final=True):
    from research.company_profile import task_entry
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper import workpaper_elements
    from research.company_profile.workpaper_review import SAVED_WIRE_FOLLOWUP_POLICY, workpaper_hash
    from utils.llm.models import LlmConfig
    from utils.llm.testing import ScriptedTransport

    deps = dependencies_for_one(root, code, bundle, purpose='controlled')
    record = deps['record']
    raw_before = deps['raw_record_path'].read_bytes()
    reader = CompanyProfileReadService(deps['output_root'])
    run_id = '6hb-controlled-' + code
    recovery = reader.plan_review_recovery(code, request_id=run_id, reading_work_id=record.work_id,
        source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY, saved_review_input=saved_wire_descriptor(bundle))
    seed = record.workpaper
    facts = {f.fact_id:f for e in workpaper_elements(seed).values() for f in e.facts}
    expected_count = 1 if code == CODES[0] else (len(facts)+9)//10-4+3
    completed = len(bundle['wires'])-3
    assert len(facts) == 52 and recovery['review_follow_up']['max_new_logical_requests'] == expected_count

    class ControlledTransport(ScriptedTransport):
        def __init__(self):
            super().__init__([])
            self.kinds = []

        async def send(self, url, headers, payload, timeout_seconds):
            body = wire_body({'request':payload})
            if 'candidates' in body:
                candidates = body['candidates']
                assert candidates, 'own-final must be nonempty'
                if code == CODES[0]:
                    assert candidates == wire_body(bundle['wires'][-1])['candidates']
                answer = dict(checked_fact_ids=[f['fact_id'] for f in candidates], checks=[dict(
                    fact_id=f['fact_id'], accepted=accept_final, evidence_ids=f['evidence_ids'],
                    explanation='CONTROLLED ONLY, not a GZ reply or independent source approval') for f in candidates])
                kind = 'final'
            elif 'repair_targets' in body:
                candidates = [t['original_fact'] for t in body['repair_targets'] if t['original_fact'] is not None]
                assert candidates, 'controlled repair must exercise nonempty saved findings'
                answer, kind = dict(repaired_facts=candidates), 'repair'
            elif 'draft' in body:
                assert code == CODES[1], 'Jingxin may only send final'
                ids = list(body.get('fact_hashes', {}))
                prior_ids = {fid for w in bundle['wires'][2:6] for fid in
                    json.loads(w['response']['choices'][0]['message']['content'])['reviewed_fact_ids']}
                assert not (set(ids) & prior_ids), 'a completed shard was resent'
                answer = dict(reviewed_fact_ids=ids, findings=[])
                kind = 'shard' if ids else 'macro'
            else:
                raise AssertionError('unexpected stage outside saved follow-up')
            self.kinds.append(kind)
            self.responses.append(dict(choices=[dict(message=dict(content=json.dumps(answer,ensure_ascii=False)),finish_reason='stop')],id='CONTROLLED'))
            return await super().send(url, headers, payload, timeout_seconds)

    config = LlmConfig.from_mapping(json.loads((REPO/'config/13_llm.json').read_text())['llm'])
    config = replace(config,profiles={n:replace(p,api_key_env='B1_CONTROLLED_KEY',requests_per_minute=0,
        retry_backoff_seconds=0) for n,p in config.profiles.items()},
        provider_resources={n:replace(r,requests_per_minute=0) for n,r in config.provider_resources.items()})
    transport = ControlledTransport()
    task = json.loads((HERE/'plans'/(code+'.planned.json')).read_text())
    task.update(authorization_status='authorized',approval_reference='OFFLINE substituted transport only; not real sending authority',
        run_id=run_id,output_root=str(deps['output_root']),checkpoint_root=str(deps['checkpoint_root']),review_plans=[recovery],
        extract=task_entry.logical_route_snapshot(config,'semantic_extraction',member_timeout_envelope=True),
        review=task_entry.logical_route_snapshot(config,'workpaper_review',member_timeout_envelope=True))
    # Prove owner-derived final-only=1/partial=5 minimum, with no test retries.
    task['budget'].update(physical_requests=expected_count,recoveries=1,max_per_logical_request=0)
    plan_file = deps['output_root'].parent/'CONTROLLED-only.json'
    plan_file.write_text(json.dumps(task,ensure_ascii=False))
    original_client = task_entry.LlmClient

    def factory(current_config, *, physical_budget):
        return original_client(current_config,physical_budget=physical_budget,transport=transport)

    with patch.dict(os.environ,{'B1_CONTROLLED_KEY':'offline-only'}), \
         patch.object(task_entry,'load_project_environment',lambda:None), \
         patch.object(task_entry,'LlmClient',factory):
        result = await task_entry.execute_configured_task(action='review_batch',storage=deps['storage'],
            execution_plan_file=plan_file,page_source=deps['page_source'],llm_config=config)
        assert result['state'] == 'completed', result
        assert len(transport.calls) == expected_count, transport.kinds
        repeated = await task_entry.execute_configured_task(action='review_batch',storage=deps['storage'],
            execution_plan_file=plan_file,page_source=deps['page_source'],llm_config=config)
        assert repeated == result and len(transport.calls) == expected_count
    reader = CompanyProfileReadService(deps['output_root'])
    profile = reader.research_profile(code)
    successor = reader._latest_by_instrument(work_id=profile['latest_reading_work_id'],include_enrichments=True)[code]
    paper, quality = successor.workpaper, successor.workpaper.quality_review
    assert quality and quality.error is None, quality
    assert quality.status in {'completed','completed_with_open_findings'}
    assert len(quality.checked_fact_ids) == len(facts)
    accepted = [f for f in quality.findings if f.resolution == 'corrected_pending_trust']
    assert bool(accepted) == accept_final
    assert quality.retained_request_ids == tuple(r['request_id'] for r in recovery['review_follow_up']['retained_stages'])
    assert len(quality.retained_request_ids) == completed
    for call in quality.calls:
        receipts = [r for r in successor.workpaper_receipts
            if r['request_id'] == call.request_id and r['purpose'] == call.purpose]
        assert len(receipts) == 1, 'every persisted review call must have one original/raw receipt'
        receipt = receipts[0]
        assert sha(receipt['raw_content'].encode()) == receipt['response_hash'] == call.response_hash
        assert json.loads(receipt['raw_content']) == receipt['response_payload']
        assert all(getattr(call,k) == receipt.get(k) for k in
            ('request_hash','source_label','model','selected_profile','logical_profile','route_fingerprint','reasoning_effort'))
    reloaded = CompanyProfileReadService(deps['output_root'])._latest_by_instrument(
        work_id=successor.work_id,include_enrichments=True)[code]
    assert reloaded.workpaper_receipts == successor.workpaper_receipts
    assert reloaded.workpaper.quality_review.calls == quality.calls
    assert paper.generation == seed.generation and paper.evidence == seed.evidence and paper.reading_scope == seed.reading_scope
    final_body = wire_body({'request':transport.calls[-1]['payload']})
    final_ids = {f['fact_id'] for f in final_body['candidates']}
    assert final_ids and {f.revised_fact.fact_id for f in accepted} <= final_ids
    query = reader.query((code,))
    exported = reader.export((code,),export_directory=deps['output_root'].parent/'export')
    fresh = CompanyProfileReadService(deps['output_root']).query((code,))
    disk = json.loads((deps['output_root'].parent/'export/annual_profiles.json').read_text())
    assert query['profiles'] and query['profiles'] == exported['profiles'] == fresh['profiles']
    assert disk['profiles'] == [profile] == [CompanyProfileReadService(deps['output_root']).research_profile(code)]
    assert deps['raw_record_path'].read_bytes() == raw_before
    assert (deps['output_root']/'company_profile_common_core.v1'/deps['raw_record_path'].name).read_bytes() == raw_before
    requests = [dict(index=i+1,kind=kind,payload_utf8_bytes=len(canonical(call['payload'])),
        reserved_input_tokens=len(canonical(call['payload']))+256,
        effective_output_tokens=call['payload'].get('max_completion_tokens',call['payload'].get('max_tokens')))
        for i,(kind,call) in enumerate(zip(transport.kinds,transport.calls,strict=True))]
    return dict(state='controlled_configured_entry_completed_NOT_REAL',owner_entry='execute_configured_task -> original TaskService -> writer',
        controlled_requests=len(transport.calls),request_kinds=transport.kinds,retained_successful_calls=completed,
        retained_request_ids=list(quality.retained_request_ids),successful_stages_resent=0,
        checked_facts=len(quality.checked_fact_ids),quality_status=quality.status,
        persisted_review_calls=len(quality.calls),every_call_has_exact_persisted_receipt=True,
        own_final_candidates=sorted(final_ids),own_final_accepted=len({f.revised_fact.fact_id for f in accepted}),
        accepted_findings=len(accepted),
        raw_record_sha256=sha(raw_before),controlled_workpaper_sha256=workpaper_hash(paper),
        author_source_scope_unchanged=True,query_export_fresh_disk_equal=True,original_input_unchanged=True,
        idempotent_no_second_send=True,owner_min_physical_preflight=expected_count,
        actual_request_sizes=requests,original_quality_review_still_null=True,controlled_output_is_future_input=False)


def resources(proof,manifest,originals):
    companies = {}
    for code in CODES:
        remaining = proof[code]['actual_request_sizes']
        expected = manifest['records'][code]['desired_remaining_logical_requests']
        assert len(remaining) == expected
        measured = sum(r['reserved_input_tokens']+r['effective_output_tokens'] for r in remaining)
        draft_bytes = len(canonical(originals[code]['record']['workpaper']))
        scenario = [dict(stage=r['kind'],input_bytes_bound=r['reserved_input_tokens']+
            (draft_bytes if code == CODES[1] and r['kind'] in {'repair','final'} else 0),output_bound=120000) for r in remaining]
        total = 2*sum(r['input_bytes_bound']+r['output_bound'] for r in scenario)+expected*4096
        cap = 1_000_000 if code == CODES[0] else 4_000_000
        assert total <= cap, (code,total,cap)
        old = manifest['records'][code]['original_ledger']
        companies[code] = dict(logical_stages=[r['kind'] for r in remaining],new_logical_max=expected,
            new_physical_max=2*expected,new_recoveries_max=expected,max_per_logical_request=1,
            logical_seconds=2700,task_seconds=expected*2700+600,new_tokens_max=cap,
            measured_controlled_reservation=measured,full_draft_bytes=draft_bytes,
            unknown_repair_length_scenario=scenario,scenario_with_recovery_and_feedback=total,
            scenario_rounded_100k=math.ceil(total/100000)*100000,old_ledger=old,
            old_plus_new_tokens_max=old['charged_tokens']+cap,old_plus_new_physical_max=old['physical_requests']+2*expected,
            priced_portion_limit_cny='10',unpriced_total_cny='unknown')
    return dict(state='ENGINEERING_READY_PROPOSAL_NOT_AUTHORIZED',companies=companies,
        group=dict(stocks=list(CODES),max_in_flight=1,seconds=17400,new_logical_max=6,new_physical_max=12,
            new_recoveries_max=6,new_tokens_max=5_000_000,old_GZ_physical=27,old_GZ_charged_tokens=1261526,
            old_GZ_unknown_reserved_tokens=380298,old_GZ_plus_new_tokens_max=6261526,unpriced_total_cny='unknown'),
        caveats=['Actual wire sizes are conservative UTF8 admission reservations, not actual tokens or fees',
            'New XZB repair scenario allows one complete original workpaper extra per repair/final and 120k output; reject any overrun',
            'Original completed calls/unknown reservations stay charged; original failure not rescored',
            'Original double-pool contracts retained; A owns final freeze, finite host and concrete external approval'],new_real_calls=0)


def run(root):
    before = protection_snapshot()
    readiness = json.loads((HERE/'readiness.json').read_text())
    manifest = json.loads((HERE/'seed-manifest.json').read_text())
    bootstrap(root)
    originals = load_originals()
    proof = {code:asyncio.run(verify_one(root,code,originals[code])) for code in CODES}
    proposal = resources(proof,manifest,originals)
    after = protection_snapshot()
    protected = ['config/13_llm.json','research/company_profile/core_skeleton.py',
        'research/company_profile/core_evidence_selection.py',*[
            p for p in before['protected_files'] if p.endswith(('original-execution.tar.gz','original-evidence-index.json'))]]
    assert before['main_files'] == after['main_files'] == 601
    assert before['main_tree_sha256'] == after['main_tree_sha256']
    assert all(before['protected_files'][p] == after['protected_files'][p] for p in protected)
    assert not NETWORK_ATTEMPTS
    readiness.update(state='engineering_ready_pending_A_freeze_and_external_approval',real_dispatch_ready=False,
        controlled_proof_passed=True,controlled=proof,main_root=before['main_root'],main_files=601,
        main_tree_sha256=before['main_tree_sha256'],protected_business_hashes_unchanged=True,
        before_owner_blockers=readiness.get('before_owner_blockers',readiness.get('blockers',[])),blockers=[],
        cli='controlled_verify.py --run-root /home/python/Quote/data/QuoteBak/company-profile-6hb-b1-<unique-host-proof>',
        network_attempts=NETWORK_ATTEMPTS,new_real_model_calls=0,git_commit=False,git_push=False)
    return {'readiness.json':readiness,'resource-proposal.json':proposal}


def main():
    check_environment()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-root',type=Path)
    parser.add_argument('--result-file',type=Path,help='One generated JSON proof in a separate explicit B1 evidence root')
    args = parser.parse_args()
    result_file = args.result_file.resolve() if args.result_file else None
    if result_file:
        relative = result_file.relative_to(BAK)
        if len(relative.parts) < 2 or not relative.parts[0].startswith('company-profile-6hb-b1-'):
            raise ValueError('result file must be under a QuoteBak/company-profile-6hb-b1-* evidence root')
        if result_file.exists():
            raise ValueError('result file already exists; never overwrite an earlier proof')
    sys.addaudithook(offline)
    if args.run_root:
        root = private_root(args.run_root)
        root.mkdir(exist_ok=False)
    else:
        root = Path(tempfile.mkdtemp(prefix='company-profile-6hb-b1-controlled-',dir=BAK))
    if result_file and result_file.is_relative_to(root):
        root.rmdir()
        raise ValueError('result file needs a separate evidence root; runtime root is deleted at exit')
    try:
        artifacts = run(root)
    finally:
        logging.shutdown()
        shutil.rmtree(root)
    artifacts['readiness.json']['cleanup']=dict(root=root.name,removed=not root.exists(),old_sources_or_other_roots_deleted=False)
    if result_file:
        result_file.parent.mkdir(parents=True,exist_ok=True)
        with result_file.open('x',encoding='utf-8') as stream:
            json.dump(artifacts,stream,ensure_ascii=False,indent=2)
            stream.write('\n')
        print('B1_RESULT_FILE='+str(result_file))
    else:
        print('B1_ARTIFACTS='+json.dumps(artifacts,ensure_ascii=False))


if __name__ == '__main__':
    main()
