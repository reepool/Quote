"""Read-only compact projection of the exact authorized HC process and ledgers."""
from __future__ import annotations

import json
from pathlib import Path
import time

ROOT=Path('/home/python/Quote/data/QuoteBak/company-profile-6hc-b2-seal-qjrrCK0p')


def read(path):
    return json.loads(path.read_text()) if path.exists() else None


def main():
    seal=read(ROOT/'seal.json')
    status=read(ROOT/'status.json')
    group=read(ROOT/'group-start.json')
    rows=[]
    for code in seal['order']:
        base=ROOT/'companies'/code
        if not (base/'entry.json').exists():continue
        ledgers=[]
        for path in (base/'checkpoints/executions').glob('*/budget.json'):
            ledger=read(path)
            ledgers.append(dict(path=str(path),physical=ledger['physical_requests'],tokens=ledger['charged_tokens'],
                recoveries=ledger.get('recoveries_used'),stopped_reason=ledger.get('stopped_reason'),
                attempts=[{k:a.get(k) for k in ('sequence','logical_request_id','profile','model','status','charged_tokens')}
                    for a in ledger['attempts']]))
        papers=[]
        for path in (base/'output/company_profile_common_core.v1').glob('*.json'):
            item=read(path)
            paper=item.get('workpaper') or {}
            quality=paper.get('quality_review') or {}
            papers.append(dict(work_id=item.get('work_id'),review_status=quality.get('status'),error=quality.get('error'),
                facts=sum(len(e.get('facts',[])) for e in paper.get('elements',{}).values())))
        rows.append(dict(code=code,entry=read(base/'entry.json'),preflight=read(base/'preflight.json'),
            ledger=ledgers,papers=papers,business_terminal=read(base/'business-terminal.json'),
            host_terminal=read(Path(seal['host_root'])/code/'terminal.json')))
    result=dict(at=time.time(),group_elapsed_seconds=time.monotonic()-group['deadline_monotonic']+180600 if group else None,
        group_status=status,rows=rows,group_terminal=read(ROOT/'group-terminal.json'),
        group_host_terminal=read(Path(seal['host_root'])/'group/terminal.json'),
        physical_all_started=sum(l['physical'] for r in rows for l in r['ledger']),
        tokens_all_started=sum(l['tokens'] for r in rows for l in r['ledger']))
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':main()
