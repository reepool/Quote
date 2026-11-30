"""Read terminal saved JSON only; never imports business owners or model clients."""
from collections import Counter
from contextlib import contextmanager
from decimal import Decimal
import fcntl
import hashlib
import json
from pathlib import Path
import time

HERE = Path('/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-independent-core-prospective20-plan-20261130')
PLAN = HERE/'a-execution-proposal.json'
TERMINAL = HERE/'execution/group-result.json'
OUTPUT = HERE/'b-resource-summary.json'

def read(path):
    return json.loads(Path(path).read_text())

def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream,'sha256').hexdigest()

def saved_profile(path):
    if not path.is_file():
        return {'path':str(path),'sha256':None,'available':False,'readings':[]}
    value=read(path)
    # Scope and authors only. Facts, evidence, claims, gaps and verdicts are not
    # copied or semantically interpreted by this resource collector.
    readings=[]
    for row in value.get('readings',[]):
        readings.append({k:row.get(k) for k in ('work_id','workpaper_sha256','origin',
            'reading_scope','generation','review_status','review_calls') if k in row})
    return {'path':str(path),'sha256':sha(path),'available':True,
        'report':value.get('report'),'base_work_id':value.get('base_work_id'),
        'latest_reading_work_id':value.get('latest_reading_work_id'),'readings':readings}

def wire_metadata(path):
    value=read(path);response=value.get('response') or {};request=value.get('request') or {}
    choices=response.get('choices') or [] if isinstance(response,dict) else []
    return {'path':str(path),'sha256':sha(path),'host':value.get('host'),
        'request_model':request.get('model'),'response_model':response.get('model') if isinstance(response,dict) else None,
        'status_code':value.get('status_code'),'error_type':value.get('error_type'),
        'physical_timeout_seconds':value.get('physical_timeout_seconds'),
        'request_logical_timeout_seconds':2450,'elapsed_seconds':value.get('elapsed_seconds'),
        'provider_request_id':value.get('provider_request_id'),
        'finish_reasons':[c.get('finish_reason') for c in choices if isinstance(c,dict)],
        'supplier_usage':response.get('usage') if isinstance(response,dict) else None}

def collect():
    if not TERMINAL.is_file():
        return False
    plan=read(PLAN)
    # The runowner holds this exact lock through terminal-file publication.
    with Path(plan['single_run_lock']).open('rb') as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        if OUTPUT.exists():
            existing=read(OUTPUT)
            if existing.get('terminal',{}).get('sha256')!=sha(TERMINAL):
                raise RuntimeError('Existing resource summary has a different terminal hash; do not overwrite')
            print(json.dumps({'state':'already_collected','path':str(OUTPUT),'sha256':sha(OUTPUT)}),flush=True)
            return True
        terminal=read(TERMINAL);marker=read(HERE/'execution/group-started.json')
        assert marker['plan_sha256']==sha(PLAN)
        sources=plan['sources'];ids=[s['instrument_id'] for s in sources]
        assert len(ids)==len(set(ids))==20
        results={r['instrument_id']:r for r in terminal['results']}
        unstarted=terminal.get('unstarted',[])
        assert set(results)|set(unstarted)==set(ids)
        assert not set(results)&set(unstarted)
        companies=[]
        for source in sources:
            stock=source['instrument_id'];run=HERE/'execution'/stock/'run'
            path=run/'budget.json';budget=read(path) if path.is_file() else None
            rp=run/'result.json';result=read(rp) if rp.is_file() else results.get(stock,{})
            attempts=(budget or {}).get('attempts',[])
            logical=Counter(str(a.get('logical_request_id') or a.get('request_id') or '') for a in attempts)
            recovery=sum(n-1 for k,n in logical.items() if k)
            no_attempt=stock in unstarted and budget is None
            companies.append({'instrument_id':stock,'group':source['group'],
                'group_position':source['group_position'],'document_version':source['document_version'],
                'started':(run/'started.json').is_file(),'unstarted':stock in unstarted,
                'terminal_state':result.get('state'),'failure_code':result.get('failure_code'),
                'error_type':result.get('error_type'),'elapsed_seconds':result.get('elapsed_seconds'),
                'physical_requests':budget.get('physical_requests') if budget else (0 if no_attempt else None),
                'charged_tokens':budget.get('charged_tokens') if budget else (0 if no_attempt else None),
                'recoveries':recovery if budget is not None else (0 if no_attempt else None),
                'recovery_basis':'additional physical sends per saved logical_request_id, fallback request_id; does not infer from attempt counter',
                'charged_cost_cny':budget.get('charged_cost_cny') if budget else ('0' if no_attempt else 'unknown'),
                'cost_status':budget.get('cost_status') if budget else ('not_started' if no_attempt else 'unknown'),
                'billing_mode':budget.get('billing_mode') if budget else None,
                'ledger_stopped_reason':budget.get('stopped_reason') if budget else None,
                'ledger_path':str(path) if budget else None,'ledger_sha256':sha(path) if budget else None,
                'result_path':str(rp) if rp.is_file() else None,'result_sha256':sha(rp) if rp.is_file() else None,
                'attempt_metadata':[{k:a.get(k) for k in ('sequence','logical_request_id','request_id',
                    'profile','source_label','model','attempt','status','finish_reason','charged_tokens',
                    'charged_cost_cny','cost_status','usage')} for a in attempts],
                'wire_receipts':[wire_metadata(p) for p in sorted((run/'wires').glob('*.json'))],
                'first':saved_profile(run/'first-api.json'),
                'final':saved_profile(run/'automatic-final-api.json')})
        known_costs=[Decimal(c['charged_cost_cny']) for c in companies if c['charged_cost_cny'] not in ('unknown',None)]
        unknown_costs=[c['instrument_id'] for c in companies if c['charged_cost_cny'] in ('unknown',None)]
        totals={k:sum(c[k] for c in companies if c[k] is not None) for k in ('physical_requests','charged_tokens','recoveries')}
        totals.update(charged_cost_cny='unknown' if unknown_costs else str(sum(known_costs,Decimal(0))),
            known_priced_cost_cny=str(sum(known_costs,Decimal(0))),unknown_fee_instrument_ids=unknown_costs,
            missing_ledger_instrument_ids=[c['instrument_id'] for c in companies if c['started'] and c['ledger_path'] is None])
        summary={'task':'6.GF','execution_contract':'6.GE fixed20 same-version once-only run',
            'state':'terminal_resource_collection_complete','resource_only':True,'new_model_calls':0,
            'collector_network_calls':0,'business_database_reads_or_dumps':0,'main79_reader_calls':0,
            'semantic_verdicts_created':0,'new_semantic_outputs_or_profiles_written':0,
            'plan':{'path':str(PLAN),'sha256':sha(PLAN),'knowledge_cutoff':plan['knowledge_cutoff']},
            'terminal':{'path':str(TERMINAL),'sha256':sha(TERMINAL)},
            'group_started':{'path':str(HERE/'execution/group-started.json'),'sha256':sha(HERE/'execution/group-started.json')},
            'fixed_denominator':20,'started_count':sum(c['started'] for c in companies),
            'unstarted':unstarted,'stop_reason':terminal.get('stop_reason'),
            'wall_seconds':terminal.get('wall_seconds'),'source_idle_wait_seconds':terminal.get('source_idle_wait_seconds'),
            'business_seconds':terminal.get('business_seconds'),'totals':totals,'companies':companies,
            'profile_consistency_scope':'First/final hashes and author/reading-scope metadata from existing saved JSON only; no query/export/fresh or HTTP calls, no accuracy/semantic completeness judgment.',
            'freshroot_retained':plan['roots']['temporary_db'],'cleanup_authorized':False,
            'notes':['Physical attempts and conservative charged tokens come from the original per-company ledger; unknown fees remain unknown.',
                'Absent first/final snapshots and unstarted issuers are explicit; a failed or unstarted issuer is not upgraded to completed.',
                'No response body, source text, facts, evidence, full database or full queue rows are copied.']}
        # One authoritative summary, exclusive creation; inputs remain unchanged.
        with OUTPUT.open('x',encoding='utf-8') as stream:
            stream.write(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
        print(json.dumps({'state':summary['state'],'path':str(OUTPUT),'sha256':sha(OUTPUT),'totals':totals}),flush=True)
        return True

def seal_original_run():
    """Hash original run files; store no DB, source text or model body copies."""
    root=Path('/home/python/Quote');plan=read(PLAN);resource=read(OUTPUT)
    assert resource['terminal']['sha256']==sha(TERMINAL)
    target=HERE/'b-original-run-seal.json'
    assert not target.exists(), 'original seal already exists; never overwrite'
    with Path(plan['single_run_lock']).open('rb') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        files={p for directory in ('execution','raw20','plans') for p in (HERE/directory).rglob('*') if p.is_file()}
        files.update(HERE/n for n in ('a-execution-proposal.json','a-preparation-proposal.json',
            'a-execution-freeze.json','a-source-reference-freeze.json','a-sample-manifest.json',
            'a-protection-baseline.json','acceptance-operator.py','reference-and-audit-method.md',
            'b-runtime-readiness.json','b-network-preflight.json') if (HERE/n).is_file())
        files.update(HERE/('a-reference-'+r['instrument_id']+'.json') for r in plan['sources'])
        for c in resource['companies']:
            for phase in ('first','final'):
                v=c[phase];assert v['available'] and sha(Path(v['path']))==v['sha256']
            assert sha(Path(c['ledger_path']))==c['ledger_sha256']
            for w in c['wire_receipts']:assert sha(Path(w['path']))==w['sha256']
        runtime=plan['runtime']['files_sha256']
        assert all(sha(Path(p))==h for p,h in runtime.items())
        manifest={str(p.relative_to(root)):sha(p) for p in sorted(files)}
        result={'task':'6.GF','type':'original_same_version_run_file_seal_before_safe_publication',
            'terminal_complete':True,'new_model_calls':0,'database_dumps':0,
            'plan_sha256':sha(PLAN),'terminal_sha256':sha(TERMINAL),'resource_summary_sha256':sha(OUTPUT),
            'runtime_bundle_sha256':plan['runtime']['bundle_sha256'],'runtime_files_sha256':runtime,
            'runtime_drift':[],'manifest':manifest,'file_count':len(manifest),
            'file_bytes':sum(p.stat().st_size for p in files),
            'coverage':{'first_api_snapshots':20,'automatic_final_api_snapshots':20,
                'wire_receipts':sum(len(c['wire_receipts']) for c in resource['companies']),
                'raw_runtime_files':sum(p.is_file() for p in (HERE/'raw20').rglob('*')),
                'execution_and_checkpoint_files':sum(p.is_file() for p in (HERE/'execution').rglob('*')),
                'typed_plans':20,'source_references':20},
            'scope':'All existing files in execution/, raw20/, plans/, exact group/source freezes, all20 source-reference hashes and relevant parameter artifacts. No facts, source prose, wire bodies or database contents copied. A audit files outside immutable run seal while human audit closes.',
            'publication_policy':'Safe publication adds separate records/files; sealed original first/final/raw/checkpoint/wire bytes and automatic scores remain unchanged. No resume/replay.',
            'freshroot_retained':plan['roots']['temporary_db'],'cleanup_authorized':False}
        with target.open('x',encoding='utf-8') as stream:
            stream.write(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
        print(json.dumps({'path':str(target),'sha256':sha(target),'file_count':len(manifest),'coverage':result['coverage']}),flush=True)

if __name__=='__main__':
    if not collect():
        print(json.dumps({'state':'pending_terminal_or_run_lock','output_written':False}),flush=True)
