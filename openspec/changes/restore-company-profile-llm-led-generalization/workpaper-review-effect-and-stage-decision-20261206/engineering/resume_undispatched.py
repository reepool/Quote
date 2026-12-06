"""Continue only four unused GX slots after fixing an operator status mistake.

Old code, results, failure flag and group clock remain byte-for-byte preserved.
No company is resubmitted and the business implementation/config are unchanged.
"""
from pathlib import Path
import asyncio
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import json
import time

import live_operator as old

HERE=Path(__file__).resolve().parent
CARD=HERE.parent
ALLOWED=('300308.SZ','603882.SH','300413.SZ','000157.SZ')
COMPLETE={'completed','completed_with_open_findings'}


def run():
    runtime=old.read(CARD/'execution/runtime.json')
    config=old.preflight(runtime)
    from review_operator import dependencies_for_one, execute_one
    root=Path(runtime['root'])
    previous=old.read(CARD/'execution/final-status.json')
    if tuple(previous['undispatched'])!=ALLOWED or previous['in_flight']:
        raise ValueError('not the exact four stopped unused slots')
    started=old.read(root/'started.json')['started_wall']
    if started!=previous['started_wall']:
        raise ValueError('original group clock changed')
    rows=[]
    for item in previous['results']:
        terminal=old.read(Path(item['run_root'])/'result.json')
        status=terminal['items'][0]['review_status']
        if terminal['state']!='completed' or status not in COMPLETE:
            raise ValueError('prior company was not actually complete')
        rows.append({**item,'original_operator_success':item['success'],'success':True,
                     'classification_correction':'existing completed_with_open_findings is a completed review'})
    if {r['instrument_id'] for r in rows}!={'000626.SZ','600926.SH'}:
        raise ValueError('unexpected prior submitted stocks')
    for code in ALLOWED:
        plan=old.read(runtime['plans'][code]['path'])
        if (root/(code+'.entry')).exists() or (Path(plan['checkpoint_root'])/'executions'/plan['run_id']/'started.json').exists():
            raise ValueError('unused company has already started: '+code)
    with (root/'resume-unused-four.json').open('x') as stream:
        json.dump({'original_started_wall':started,'old_status_sha256':old.sha(CARD/'execution/final-status.json'),
            'operator_sha256':old.sha(__file__),'companies':ALLOWED,'new_window':False,
            'reset_company_or_group_budget':False},stream)
    pending=list(ALLOWED)
    active={}
    stop=None
    deadline=started+18600

    def one(code):
        old.verify(runtime)
        path=Path(runtime['plans'][code]['path'])
        with (root/(code+'.entry')).open('x') as stream:stream.write(str(time.time()))
        try:
            deps=dependencies_for_one(code,config_dir=Path(runtime['app'])/'config')
            result=asyncio.run(execute_one(path,**deps))
            old.save(root/'terminals'/(code+'.json'),result)
            row=old.terminal_summary(code,path,result)
            row['success']=result.get('state')=='completed' and row['item'].get('review_status') in COMPLETE
            return row
        except Exception as exc:
            detail={'error_type':type(exc).__name__,'message':str(exc)[:600]}
            old.save(root/'terminals'/(code+'.exception.json'),detail)
            return old.terminal_summary(code,path,{'state':'failed','error_type':type(exc).__name__},error=detail)

    def status():
        value={'state':'running' if active else 'terminal','started_wall':started,
            'elapsed_seconds':time.time()-started,'results':rows,'in_flight':list(active.values()),
            'undispatched':pending,'stop_reason':stop,'max_in_flight':2,'original_clock_preserved':True,
            'physical_requests':sum(r['physical_requests'] for r in rows),
            'conservative_tokens':sum(r['conservative_tokens'] for r in rows)}
        old.save(root/'status-resumed.json',value)
        old.save(CARD/'execution/status-resumed.json',value)

    with ThreadPoolExecutor(max_workers=2) as executor:
        while pending or active:
            while pending and len(active)<2 and stop is None:
                if time.time()+6000>deadline:
                    stop='insufficient_original_group_time_for_another_company'
                    break
                code=pending.pop(0)
                active[executor.submit(one,code)]=code
                status()
            if not active:break
            done,_=wait(active,timeout=30,return_when=FIRST_COMPLETED)
            for future in done:
                active.pop(future)
                row=future.result()
                rows.append(row)
                print(json.dumps(row,ensure_ascii=False),flush=True)
                if not row['success']:
                    text=json.dumps(row['failure_detail'],ensure_ascii=False).lower()
                    if any(t in text for t in ('authentication','api key','unauthorized','401','403')):
                        stop='authentication_or_permission_failure'
                    if len(rows)>=2 and not rows[-2]['success'] and row['failure_key'] and row['failure_key']==rows[-2]['failure_key']:
                        stop='two_consecutive_same_root_failures'
                    if row['failure_key'] is None:stop='unclassified_terminal_failure_requires_source_inspection'
                if sum(r['physical_requests'] for r in rows)>72 or sum(r['conservative_tokens'] for r in rows)>6000000:
                    stop='group_resource_contract_exceeded'
            status()
    status()
    old.save(CARD/'execution/final-status-resumed.json',old.read(root/'status-resumed.json'))
    print(json.dumps({'state':'group_finished','entries':len(rows),'undispatched':pending,'stop':stop}),flush=True)


if __name__=='__main__':run()
