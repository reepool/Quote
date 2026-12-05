"""Settle exact per-task ledgers once all authorized commands have terminated."""
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path
from zoneinfo import ZoneInfo
import hashlib,json

REPO=Path('/home/python/Quote')
RUN=REPO/'data/QuoteBak/company-profile-6gv-runtime-20261205'
LAST=REPO/'data/QuoteBak/company-profile-6gv-unused-controller-20261205'
OUT=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-repair-and-remaining-delivery-20261205/execution'
PAIR=REPO/'data/QuoteBak/company-profile-6gv-pair-20261205'


def read(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()


assert (LAST/'receipts/dispatched.json').exists()
codes=read(RUN/'source/cohort.json')['order']
submitted_old=read(RUN/'receipts/dispatched.json')['submitted']
submitted_new=read(LAST/'receipts/dispatched.json')['submitted']
assert not set(submitted_old)&set(submitted_new)
rows=[]
def ledger(code,task,root,phase,terminal=None):
    p=root/'checkpoints/executions'/task/'budget.json'
    if not p.is_file():
        return {'instrument_id':code,'task_id':task,'phase':phase,'state':'not_started','physical_requests':None,'conservative_tokens':None,'accuracy':'not_assessed'}
    d=read(p);attempts=d.get('attempts',[])
    groups=Counter(a.get('logical_request_id') or a['request_id'] for a in attempts)
    wires=sorted((p.parent/'receipts').glob('*.json'))
    assert len(attempts)==d['physical_requests']==len(wires)
    assert sum(a['charged_tokens'] for a in attempts)==d['charged_tokens']
    known=Counter();unknown=0
    for a in attempts:
        u=a.get('usage')
        if isinstance(u,dict):
            for k,v in u.items():
                if isinstance(v,(int,float)):known[k]+=v
        else:unknown+=1
    row={'instrument_id':code,'task_id':task,'phase':phase,'state':terminal['state'] if terminal else 'completed',
        'physical_requests':d['physical_requests'],'conservative_tokens':d['charged_tokens'],
        'recoveries':sum(max(0,n-1) for n in groups.values()),'cost_cny':d['charged_cost_cny'],
        'actual_models':dict(Counter(a.get('model','unknown') for a in attempts)),
        'actual_profile_attempts':dict(Counter(a.get('profile','unknown') for a in attempts)),
        'reported_usage_sum':dict(known),'unknown_usage_attempts':unknown,
        'original_ledger_sha256':sha(p),'retained_old_model_calls_charged_again':False,
        'ledger_path':str(p),'new_physical_receipts':[{'path':str(w),'sha256':sha(w)} for w in wires]}
    if terminal:
        row.update(created_at=terminal['created_at'],updated_at=terminal['updated_at'],
            task_elapsed_seconds=(datetime.fromisoformat(terminal['updated_at'])-datetime.fromisoformat(terminal['created_at'])).total_seconds())
    return row
for name,code in [('jinhua','920015.BJ'),('tielong','600125.SH')]:
    root=REPO/'data/QuoteBak/company-profile-6gv-b2-20261205/plans'/name
    rows.append(ledger(code,'6gv-saved-'+name,root,'saved_response_missing_repair_and_final'))
requestids=read(RUN/'seal.json')['request_ids']
for code in codes:
    task='profile-http-'+hashlib.sha256(requestids[code].encode()).hexdigest()[:32]
    owner=LAST if code in submitted_new else RUN
    terminal_file=owner/'receipts/http'/(code+'-terminal.json')
    terminal=read(terminal_file)['status'] if terminal_file.exists() else None
    if terminal is None:assert code not in submitted_old+submitted_new
    phase=('new_remaining_five_repaired_app' if code in submitted_new else
           'new_first_eight_original_app' if code in submitted_old else 'unused_remaining_slot_not_started')
    rows.append(ledger(code,task,RUN,phase,terminal))
active=[r for r in rows if r['state']!='not_started']
totals={key:sum(r[key] for r in active) for key in ['physical_requests','conservative_tokens','recoveries']}
assert totals['physical_requests']<=432 and totals['conservative_tokens']<=67000000 and totals['recoveries']<=168
totals['cost_cny']='unknown' if any(r['cost_cny']=='unknown' for r in active) else str(sum(float(r['cost_cny']) for r in active))
end=max(datetime.fromisoformat(r['updated_at']).timestamp() for r in active if 'updated_at' in r)
clock=read(PAIR/'A-card-clock.json')
wall=end-clock['started_wall'];assert 0<wall<=104400
result={'scope':'this GV card only; old GU resource use retained separately',
    'totals':totals,'companies':rows,'same_clock':clock,
    'elapsed':{'whole_business_wall_seconds':wall,
        'start_Asia_Shanghai':datetime.fromtimestamp(clock['started_wall'],timezone.utc).astimezone(ZoneInfo('Asia/Shanghai')).isoformat(),
        'last_company_terminal_Asia_Shanghai':datetime.fromtimestamp(end,timezone.utc).astimezone(ZoneInfo('Asia/Shanghai')).isoformat(),
        'summed_13_task_seconds':sum(r.get('task_elapsed_seconds',0) for r in rows),
        'offline_preparation_and_post_run_audit_included':False,'manual_active_development_and_audit':'not_precisely_measured'},
    'states':dict(Counter(r['state'] for r in rows)),
    'phase_counts':dict(Counter(r['phase'] for r in rows)),
    'no_supplier_price_or_total_RMB_promise':True,
    'reasoning_body':'not retained by protocol transport; numeric reasoning usage telemetry remains',
    'same_HTTP_window':{'original_max':13,'old_accepted':8,'new_accepted':len(submitted_new),
        'final_accepted':8+len(submitted_new),'old_eight_not_resubmitted':True,'clock_reset':False}}
with (OUT/'resources.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
print(json.dumps({'totals':totals,'whole_wall_seconds':wall,'states':result['states']}))
