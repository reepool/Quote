"""Settle this fixed GX card's actual ledgers and preserve one raw archive."""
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
    runtime=read(HERE/'execution/runtime.json')
    root=Path(runtime['root'])
    status=read(HERE/'execution/final-status-resumed.json')
    if status['in_flight']:raise ValueError('still running')
    rows=[]
    inputs=[]
    for code in runtime['order']:
        plan_path=Path(runtime['plans'][code]['path'])
        plan=read(plan_path)
        run=Path(plan['checkpoint_root'])/'executions'/plan['run_id']
        if not (run/'started.json').exists():
            rows.append({'instrument_id':code,'state':'not_started','physical_requests':0,'conservative_tokens':0,'recoveries':0})
            continue
        ledger=read(run/'budget.json')
        attempts=ledger['attempts']
        wires=sorted((run/'receipts').glob('*.json'))
        assert ledger['physical_requests']==len(attempts)==len(wires)
        assert ledger['charged_tokens']==sum(a['charged_tokens'] for a in attempts)
        grouped=Counter(a['logical_request_id'] for a in attempts)
        recoveries=sum(n-1 for n in grouped.values())
        assert ledger['physical_requests']<=12 and ledger['charged_tokens']<=1000000 and recoveries<=6
        assert all(n<=2 for n in grouped.values())
        usage=Counter()
        for attempt in attempts:
            if attempt.get('usage'):
                usage.update({k:v for k,v in attempt['usage'].items() if isinstance(v,(int,float))})
        terminal=read(run/'result.json')
        row={'instrument_id':code,'state':terminal['state'],'items':terminal.get('items'),
            'physical_requests':ledger['physical_requests'],'conservative_tokens':ledger['charged_tokens'],
            'recoveries':recoveries,'actual_models':dict(Counter(a['model'] for a in attempts)),
            'actual_profiles':dict(Counter(a['profile'] for a in attempts)),
            'reported_usage_sum':dict(usage),'unknown_usage_attempts':sum(a.get('usage') is None for a in attempts),
            'cost_cny':ledger['charged_cost_cny'],'ledger_sha256':sha(run/'budget.json'),
            'old_retained_extraction_calls_charged_again':False}
        rows.append(row)
        stock=Path(plan['output_root']).parent
        for base in (stock/'output',stock/'checkpoints'):
            for path in sorted(base.rglob('*.json')):
                inputs.append((path,'companies/'+code+'/'+str(path.relative_to(stock))))
        inputs.append((plan_path,'authorized_plans/'+plan_path.name))
    for name,digest in runtime['source_files'].items():
        path=Path(runtime['app'])/name
        assert sha(path)==digest
        inputs.append((path,'frozen_app/'+name))
    totals={key:sum(r[key] for r in rows) for key in ('physical_requests','conservative_tokens','recoveries')}
    assert totals['physical_requests']<=72 and totals['conservative_tokens']<=6000000
    elapsed=status['elapsed_seconds']
    assert elapsed<=18600
    resource={'scope':'This one6.GX card only; six independent company ledgers; old retained author calls are not billed again.',
        'companies':rows,'totals':totals,'cost_cny':'unknown' if any(r.get('cost_cny')=='unknown' for r in rows) else 'see individual ledgers',
        'business_wall_seconds':elapsed,'same_original_group_started_wall':status['started_wall'],
        'business_wall_includes_operator_pause_and_same_card_continuation':True,
        'preparation_and_independent_audit_time_included':False,
        'unpriced_cost_is_not_zero_or_a_total_RMB_cap':True,
        'original_false_stop_preserved':'execution/final-status.json',
        'final_status':'execution/final-status-resumed.json'}
    with (HERE/'execution/resources.json').open('x') as stream:json.dump(resource,stream,ensure_ascii=False,indent=2)
    archive=HERE/'execution/original-execution.tar.gz'
    entries=[]
    with tarfile.open(archive,'x:gz') as tar:
        for path,name in inputs:
            if path.name=='.env' or path.suffix in {'.db','.pdf'}:raise ValueError('excluded private or duplicate asset')
            entries.append({'path':name,'sha256':sha(path),'bytes':path.stat().st_size})
            tar.add(path,arcname=name,recursive=False)
    proof={'archive':archive.name,'sha256':sha(archive),'bytes':archive.stat().st_size,
        'files':entries,'excluded':['dotenv and credentials','development databases','full PDF/native cache duplicate'],
        'original_sources':'Exact report/cache hashes and original selected spans are in engineering/input-manifest.json and saved records.'}
    with tarfile.open(archive,'r:gz') as tar:
        for entry in entries:
            assert hashlib.sha256(tar.extractfile(entry['path']).read()).hexdigest()==entry['sha256']
    proof['all_archived_hashes_verified']=True
    with (HERE/'execution/original-evidence-index.json').open('x') as stream:json.dump(proof,stream,ensure_ascii=False,indent=2)
    print(json.dumps({'totals':totals,'business_wall_seconds':elapsed,'archive_files':len(entries),'archive_bytes':archive.stat().st_size,'cost':'unknown'}))


if __name__=='__main__':main()
