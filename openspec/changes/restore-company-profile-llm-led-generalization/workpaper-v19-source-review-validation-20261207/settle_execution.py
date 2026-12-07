"""Settle this fixed GY card once terminal and archive one exact raw authority."""
from pathlib import Path
from collections import Counter
import hashlib
import json
import tarfile

HERE=Path(__file__).resolve().parent
REPO=Path('/home/python/Quote')


def read(path):return json.loads(Path(path).read_text())
def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    runtime=read(HERE/'execution/runtime.json');approval=read(HERE/'approval.json')
    terminal=read(HERE/'execution/final-status.json')
    if terminal['in_flight']:raise ValueError('still running')
    rows=[];inputs=[]
    for code in runtime['order']:
        plan_path=Path(runtime['plans'][code]['path']);plan=read(plan_path)
        run=Path(plan['checkpoint_root'])/'executions'/plan['run_id']
        if not(run/'started.json').exists():
            rows.append({'instrument_id':code,'state':'not_started','physical_requests':0,'conservative_tokens':0,'recoveries':0})
            continue
        ledger=read(run/'budget.json');attempts=ledger['attempts'];wires=sorted((run/'receipts').glob('*.json'))
        assert ledger['physical_requests']==len(attempts)==len(wires)
        assert ledger['charged_tokens']==sum(a['charged_tokens']for a in attempts)
        logical=Counter(a['logical_request_id']for a in attempts);recoveries=sum(n-1 for n in logical.values())
        assert max(logical.values(),default=0)<=2 and recoveries<=6
        assert ledger['charged_tokens']<=approval['per_company_tokens'][code]
        assert ledger['physical_requests']<=approval['per_company_physical'][code]
        usage=Counter();unknown=0;zero=0;cached_reporters=0;reasoning_reporters=0
        for attempt in attempts:
            u=attempt.get('usage')
            if u:
                usage.update({k:v for k,v in u.items()if isinstance(v,int)and not isinstance(v,bool)})
                cached_reporters+=isinstance(u.get('cached_tokens'),int)
                reasoning_reporters+=isinstance(u.get('reasoning_tokens'),int)
            elif attempt.get('usage_status')=='http_rejected_no_inference':
                assert attempt['charged_tokens']==0 and attempt['charged_cost_cny']=='0'
                zero+=1
            else:unknown+=1
        result=read(run/'result.json')
        item=(result.get('items')or[{}])[0]
        quality=None
        if item.get('work_id'):
            path=Path(plan['output_root'])/'company_profile_common_core.v1'/(item['work_id']+'.json')
            quality=read(path)['workpaper'].get('quality_review')
        rows.append({'instrument_id':code,'state':result['state'],'items':result.get('items'),
            'physical_requests':ledger['physical_requests'],'conservative_tokens':ledger['charged_tokens'],
            'recoveries':recoveries,'actual_models':dict(Counter(a['model']for a in attempts)),
            'actual_profiles':dict(Counter(a['profile']for a in attempts)),
            'reported_usage_sum':dict(usage),'unknown_reserved_attempts':unknown,
            'http_rejected_no_inference_count':zero,'cached_token_reporting_attempts':cached_reporters,
            'reasoning_token_reporting_attempts':reasoning_reporters,
            'cost_cny':ledger['charged_cost_cny'],'ledger_sha256':sha(run/'budget.json'),
            'pool_source_summary':ledger.get('pool_source_summary'),
            'review_calls':[{'purpose':c['purpose'],'request_id':c['request_id'],'model':c.get('model'),'source_label':c.get('source_label'),'reasoning_effort':c.get('reasoning_effort')}for c in(quality or{}).get('calls',[])],
            'old_retained_extraction_calls_charged_again':False})
        stock=Path(plan['output_root']).parent
        for base in(stock/'output',stock/'checkpoints'):
            for path in sorted(base.rglob('*.json')):inputs.append((path,'companies/'+code+'/'+str(path.relative_to(stock))))
        inputs.append((plan_path,'authorized_plans/'+plan_path.name))
    for name,digest in runtime['source_files'].items():
        path=Path(runtime['app'])/name;assert sha(path)==digest;inputs.append((path,'frozen_app/'+name))
    totals={key:sum(r[key]for r in rows)for key in('physical_requests','conservative_tokens','recoveries')}
    assert totals['physical_requests']<=81 and totals['conservative_tokens']<=18500000
    assert terminal['elapsed_seconds']<=36600
    totals['http_rejected_no_inference_count']=sum(r.get('http_rejected_no_inference_count',0)for r in rows)
    totals['unknown_reserved_attempts']=sum(r.get('unknown_reserved_attempts',0)for r in rows)
    totals['reported_total_tokens']=sum(r.get('reported_usage_sum',{}).get('total_tokens',0)for r in rows)
    totals['reported_cached_tokens']=sum(r.get('reported_usage_sum',{}).get('cached_tokens',0)for r in rows)
    totals['reported_reasoning_tokens']=sum(r.get('reported_usage_sum',{}).get('reasoning_tokens',0)for r in rows)
    gx=read(HERE.parent/'workpaper-review-effect-and-stage-decision-20261206/execution/resources.json')
    resource={'scope':'This one GY fixed-six original-input comparison only; eighteen-million-five-hundred-thousand is a ceiling, not actual supplier tokens.',
        'companies':rows,'totals':totals,'cost_cny':'unknown'if any(r.get('cost_cny')=='unknown'for r in rows)else'see company ledgers',
        'business_wall_seconds':terminal['elapsed_seconds'],'started_wall':terminal['started_wall'],
        'preparation_and_independent_audit_time_included':False,
        'cache_and_reasoning_are_reported_breakdowns_not_added_again_to_total':True,
        'ledger_zero_release_does_not_prove_zero_supplier_invoice':True,
        'cache_counts_do_not_prove_full_report_prefix_hit_or_cross_model_cache':True,
        'original_GX_comparator':{'conservative_tokens':gx['totals']['conservative_tokens'],'physical_requests':gx['totals']['physical_requests'],'business_wall_seconds':gx['business_wall_seconds'],'old_ledger_unchanged':True,
            'comparison_limit':'v19 uses more logical stages and a different HTTP-rejection ledger policy. Do not call the ledger difference real inference or price savings.'}}
    with(HERE/'execution/resources.json').open('x')as stream:json.dump(resource,stream,ensure_ascii=False,indent=2)
    archive=HERE/'execution/original-execution.tar.gz';entries=[]
    with tarfile.open(archive,'x:gz')as tar:
        for path,name in inputs:
            if path.name=='.env'or path.suffix in{'.db','.pdf'}:raise ValueError('excluded secret/database/source duplicate')
            entries.append({'path':name,'sha256':sha(path),'bytes':path.stat().st_size});tar.add(path,arcname=name,recursive=False)
    with tarfile.open(archive,'r:gz')as tar:
        for entry in entries:assert hashlib.sha256(tar.extractfile(entry['path']).read()).hexdigest()==entry['sha256']
    index={'archive':archive.name,'sha256':sha(archive),'bytes':archive.stat().st_size,'files':entries,'all_archived_hashes_verified':True,
        'excluded':['dotenv/credentials','development databases','wholePDF/native cache duplicates'],
        'source_authority':'engineering/input-manifest.json retains exact formal PDF/native source and originalseed hashes.'}
    with(HERE/'execution/original-evidence-index.json').open('x')as stream:json.dump(index,stream,ensure_ascii=False,indent=2)
    print(json.dumps({'totals':totals,'business_wall_seconds':terminal['elapsed_seconds'],'archive_files':len(entries),'archive_bytes':archive.stat().st_size,'cost':'unknown'}))


if __name__=='__main__':main()
